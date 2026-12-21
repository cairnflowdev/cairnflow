// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

package cairn

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestBuildWorkerWSURL(t *testing.T) {
	got, err := BuildWorkerWSURL("http://127.0.0.1:8080", "orders", true, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "ws://127.0.0.1:8080/workers/connect?pool=orders" {
		t.Fatalf("got %q", got)
	}

	got, err = BuildWorkerWSURL("https://cairn.example.com/api/", "orders.v2", false, "acme")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "wss://cairn.example.com/api/workers/connect?activate=false&pool=orders.v2&tenant=acme" {
		t.Fatalf("got %q", got)
	}

	got, err = BuildWorkerWSURL("wss://cairn.example.com/workers/connect", "worker_1-a", true, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != "wss://cairn.example.com/workers/connect?pool=worker_1-a" {
		t.Fatalf("got %q", got)
	}

	for _, badPool := range []string{"", "bad/pool", "has space", strings.Repeat("a", 129)} {
		_, err := BuildWorkerWSURL("http://127.0.0.1:8080", badPool, true, "")
		var pe *PullError
		if !errors.As(err, &pe) || pe.Code != PullErrorInvalidConfig {
			t.Fatalf("pool %q: want PullErrorInvalidConfig, got %v", badPool, err)
		}
	}
	for _, badURL := range []string{"http://127.0.0.1:8080?x=1", "http://127.0.0.1:8080#frag", "ftp://127.0.0.1:8080"} {
		_, err := BuildWorkerWSURL(badURL, "ok", true, "")
		var pe *PullError
		if !errors.As(err, &pe) || pe.Code != PullErrorInvalidConfig {
			t.Fatalf("url %q: want PullErrorInvalidConfig, got %v", badURL, err)
		}
	}
}

func TestConnectWorkerRejectsFatalHTTPStatus(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid api key"}`))
		}),
	}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	svc := NewService("Dummy", Handler("ok", func(_ Context, _ struct{}) (int, error) { return 1, nil }))
	err = ConnectWorker(context.Background(), PullConfig{
		URL:    "http://" + ln.Addr().String(),
		Pool:   "auth-check",
		APIKey: "cf_bad",
	}, svc)
	var pe *PullError
	if !errors.As(err, &pe) || pe.Code != PullErrorRejected || pe.Status != http.StatusUnauthorized {
		t.Fatalf("want PullErrorRejected(401), got %v", err)
	}
}

func TestConnectWorkerReconnectsAfterDrop(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	var upgrades atomic.Int32
	doneSrv := make(chan struct{})
	defer close(doneSrv)

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				br := bufio.NewReader(conn)
				req, err := http.ReadRequest(br)
				if err != nil {
					return
				}
				wsKey := req.Header.Get("Sec-WebSocket-Key")
				sum := sha1.Sum([]byte(wsKey + wsGUID))
				accept := base64.StdEncoding.EncodeToString(sum[:])
				_, _ = fmt.Fprintf(conn,
					"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\nSec-WebSocket-Protocol: %s\r\n\r\n",
					accept, PullSubprotocol,
				)
				n := upgrades.Add(1)
				if n == 1 {
					// Abruptly close the first tunnel to trigger reconnect.
					time.Sleep(20 * time.Millisecond)
					return
				}
				<-doneSrv
			}(c)
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var connects atomic.Int32
	var disconnects atomic.Int32
	svc := NewService("Dummy", Handler("ok", func(_ Context, _ struct{}) (int, error) { return 1, nil }))

	errc := make(chan error, 1)
	go func() {
		errc <- ConnectWorker(ctx, PullConfig{
			URL:                 "http://" + ln.Addr().String(),
			Pool:                "reconn-unit",
			ReconnectMinBackoff: 30 * time.Millisecond,
			ReconnectMaxBackoff: 100 * time.Millisecond,
			DrainTimeout:        200 * time.Millisecond,
			OnConnect: func(_ string, _ int) {
				if connects.Add(1) >= 2 {
					cancel()
				}
			},
			OnDisconnect: func(_ string, _ time.Duration) {
				disconnects.Add(1)
			},
		}, svc)
	}()

	select {
	case err := <-errc:
		if err != nil {
			t.Fatalf("ConnectWorker returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatalf("timed out waiting for reconnect (connects=%d, disconnects=%d)", connects.Load(), disconnects.Load())
	}
	if connects.Load() < 2 || disconnects.Load() < 1 || upgrades.Load() < 2 {
		t.Fatalf("expected >=2 connects and >=1 disconnect, got connects=%d disconnects=%d upgrades=%d",
			connects.Load(), disconnects.Load(), upgrades.Load())
	}
}
