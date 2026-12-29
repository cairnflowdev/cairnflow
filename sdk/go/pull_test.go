// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

package cairn

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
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
	for _, badURL := range []string{
		"http://127.0.0.1:8080?x=1",
		"http://127.0.0.1:8080#frag",
		"ftp://127.0.0.1:8080",
		"http://:8080",
		"http://user:pass@127.0.0.1:8080",
		"http://127.0.0.1:8080/bad\r\npath",
	} {
		_, err := BuildWorkerWSURL(badURL, "ok", true, "")
		var pe *PullError
		if !errors.As(err, &pe) || pe.Code != PullErrorInvalidConfig {
			t.Fatalf("url %q: want PullErrorInvalidConfig, got %v", badURL, err)
		}
	}
}

func TestConnectWorkerRejectsHeaderInjectionAPIKey(t *testing.T) {
	svc := NewService("Dummy", Handler("ok", func(_ Context, _ struct{}) (int, error) { return 1, nil }))
	for _, badKey := range []string{"cf_key\r\nX-Injected: 1", "cf_key\n", "cf key", "cf_\x00key"} {
		err := ConnectWorker(context.Background(), PullConfig{
			URL:    "http://127.0.0.1:8080",
			Pool:   "hdr-check",
			APIKey: badKey,
		}, svc)
		var pe *PullError
		if !errors.As(err, &pe) || pe.Code != PullErrorInvalidConfig {
			t.Fatalf("apiKey %q: want PullErrorInvalidConfig, got %v", badKey, err)
		}
	}
}

func TestWSByteConnFramingAndNoCloseDeadlock(t *testing.T) {
	// 1. Fragmented Binary (0x2 FIN=0 + 0x0 FIN=1) + interleaved Ping -> Pong.
	clientRaw, serverRaw := net.Pipe()
	conn := newWSByteConn(clientRaw, bufio.NewReader(clientRaw))
	defer conn.Close()
	defer serverRaw.Close()

	go func() {
		// Binary fragment 1: "hel"
		_, _ = serverRaw.Write([]byte{0x02, 0x03, 'h', 'e', 'l'})
		// Interleaved Ping: "hi"
		_, _ = serverRaw.Write([]byte{0x89, 0x02, 'h', 'i'})
		// Continuation final fragment: "lo"
		_, _ = serverRaw.Write([]byte{0x80, 0x02, 'l', 'o'})
	}()

	// Read client Pong on server side (client frames are masked).
	pongDone := make(chan []byte, 1)
	go func() {
		var hdr [2]byte
		if _, err := io.ReadFull(serverRaw, hdr[:]); err != nil {
			return
		}
		n := int(hdr[1] & 0x7f)
		var mask [4]byte
		_, _ = io.ReadFull(serverRaw, mask[:])
		pay := make([]byte, n)
		_, _ = io.ReadFull(serverRaw, pay)
		for i := range pay {
			pay[i] ^= mask[i&3]
		}
		if hdr[0]&0x0f == 0xa {
			pongDone <- pay
		}
	}()

	buf := make([]byte, 5)
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("ReadFull fragmented: %v", err)
	}
	if string(buf) != "hello" {
		t.Fatalf("want %q, got %q", "hello", string(buf))
	}
	select {
	case p := <-pongDone:
		if !bytes.Equal(p, []byte("hi")) {
			t.Fatalf("want pong %q, got %q", "hi", string(p))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Pong")
	}

	// 2. Protocol violations: masked server frame, non-zero RSV, oversized frame (>256 KiB).
	for _, tc := range []struct {
		name  string
		frame []byte
	}{
		{"masked", []byte{0x82, 0x81, 1, 2, 3, 4, 5}},
		{"rsv", []byte{0x92, 0x00}},
		{"oversized", func() []byte {
			b := make([]byte, 10)
			b[0] = 0x82
			b[1] = 127
			binary.BigEndian.PutUint64(b[2:10], wsMaxFrameSize+1)
			return b
		}()},
		{"one_byte_close", []byte{0x88, 0x01, 0x00}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cRaw, sRaw := net.Pipe()
			ws := newWSByteConn(cRaw, bufio.NewReader(cRaw))
			defer ws.Close()
			defer sRaw.Close()
			go func() {
				_, _ = sRaw.Write(tc.frame)
				_, _ = io.Copy(io.Discard, sRaw)
			}()
			var out [16]byte
			if _, err := ws.Read(out[:]); err == nil {
				t.Fatalf("%s: expected protocol error, got nil", tc.name)
			}
		})
	}

	// 3. Deadlock regression: Close() while Write() is blocked on an unread pipe must not deadlock.
	cRaw, sRaw := net.Pipe()
	defer sRaw.Close()
	ws := newWSByteConn(cRaw, bufio.NewReader(cRaw))
	writeReturned := make(chan error, 1)
	go func() {
		_, err := ws.Write([]byte("blocked-write"))
		writeReturned <- err
	}()
	time.Sleep(30 * time.Millisecond)
	closeDone := make(chan struct{})
	go func() {
		_ = ws.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("wsByteConn.Close() deadlocked while Write() was blocked")
	}
	select {
	case err := <-writeReturned:
		if err == nil {
			t.Fatal("expected blocked Write() to fail after Close()")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked Write() did not unblock after Close()")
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

func TestPullRevisionBidiDefaultAndFatalCloseCode(t *testing.T) {
	u, err := buildWorkerWSURL("https://api.example.com", "orders", true, "", "sha-abc")
	if err != nil {
		t.Fatal(err)
	}
	if u != "wss://api.example.com/workers/connect?pool=orders&revision=sha-abc" {
		t.Fatalf("unexpected ws url: %s", u)
	}

	// Verify ConnectWorker defaults to BIDI_STREAM and RequestResponse() overrides it.
	svc := NewService("Dummy", Handler("ok", func(_ Context, _ struct{}) (int, error) { return 1, nil }))
	epBidi, err := newEndpoint([]ServeOption{Bidi(), svc})
	if err != nil || !epBidi.cfg.bidi {
		t.Fatalf("expected bidi=true, err=%v", err)
	}
	epRR, err := newEndpoint([]ServeOption{Bidi(), svc, RequestResponse()})
	if err != nil || epRR.cfg.bidi {
		t.Fatalf("expected RequestResponse() to override Bidi(), bidi=%v err=%v", epRR.cfg.bidi, err)
	}

	// Server accepts upgrade then immediately sends WS Close 4401 ("key revoked").
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	var upgrades atomic.Int32
	var seenQuery atomic.Value
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				req, err := http.ReadRequest(bufio.NewReader(conn))
				if err != nil {
					return
				}
				seenQuery.Store(req.URL.RawQuery)
				wsKey := req.Header.Get("Sec-WebSocket-Key")
				sum := sha1.Sum([]byte(wsKey + wsGUID))
				accept := base64.StdEncoding.EncodeToString(sum[:])
				_, _ = fmt.Fprintf(conn,
					"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\nSec-WebSocket-Protocol: %s\r\n\r\n",
					accept, PullSubprotocol,
				)
				upgrades.Add(1)
				reason := []byte("key revoked")
				frame := make([]byte, 2+2+len(reason))
				frame[0] = 0x88
				frame[1] = byte(2 + len(reason))
				binary.BigEndian.PutUint16(frame[2:4], 4401)
				copy(frame[4:], reason)
				_, _ = conn.Write(frame)
			}(c)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = ConnectWorker(ctx, PullConfig{
		URL:                 "http://" + ln.Addr().String(),
		Pool:                "rev-close",
		Revision:            "v42",
		ReconnectMinBackoff: 20 * time.Millisecond,
		ReconnectMaxBackoff: 50 * time.Millisecond,
	}, svc)
	var pe *PullError
	if !errors.As(err, &pe) || pe.Code != PullErrorRejected || pe.Status != 4401 || pe.Body != "key revoked" {
		t.Fatalf("expected fatal PullError 4401 'key revoked', got %#v", err)
	}
	if upgrades.Load() != 1 {
		t.Fatalf("expected 1 upgrade (no reconnect on 4401), got %d", upgrades.Load())
	}
	if q, _ := seenQuery.Load().(string); !strings.Contains(q, "revision=v42") {
		t.Fatalf("expected revision=v42 in query, got %q", q)
	}
}
