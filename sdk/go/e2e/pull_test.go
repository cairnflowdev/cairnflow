// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	cairn "github.com/cairnflowdev/cairnflow/sdk/go"
	"github.com/cairnflowdev/cairnflow/sdk/go/client"
)

func identityKID(t *testing.T, n *node) string {
	t.Helper()
	code, body := n.must(t, http.MethodGet, "/identity", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /identity: %d %s", code, body)
	}
	var out struct {
		Keys []struct {
			KID string `json:"kid"`
		} `json:"keys"`
	}
	if err := json.Unmarshal(body, &out); err != nil || len(out.Keys) == 0 {
		t.Fatalf("bad /identity body: %s", body)
	}
	return out.Keys[0].KID
}

func pullDeployments(t *testing.T, n *node, pool string) []string {
	t.Helper()
	code, body := n.must(t, http.MethodGet, "/deployments", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /deployments: %d %s", code, body)
	}
	var rows []struct {
		ID       string `json:"id"`
		Endpoint string `json:"endpoint"`
	}
	if err := json.Unmarshal(body, &rows); err != nil {
		t.Fatalf("bad /deployments body: %s", body)
	}
	want := "pull://" + pool
	var ids []string
	for _, r := range rows {
		if r.Endpoint == want {
			ids = append(ids, r.ID)
		}
	}
	return ids
}

func TestPullWorkerBidiAndGracefulDrain(t *testing.T) {
	n := startNode(t)
	kid := identityKID(t, n)

	type submitIn struct {
		Amount int `json:"amount"`
	}
	type submitOut struct {
		Receipt string `json:"receipt"`
		Total   int    `json:"total"`
	}
	type slowIn struct {
		Tag string `json:"tag"`
	}
	type slowOut struct {
		Done string `json:"done"`
	}

	var runCount atomic.Int32
	slowStarted := make(chan struct{}, 1)
	releaseSlow := make(chan struct{})

	makeObj := func() *cairn.ServiceDef {
		return cairn.NewObject("GoPullOrders",
			cairn.Exclusive("submit", func(ctx cairn.ObjectContext, in submitIn) (submitOut, error) {
				total, _, err := cairn.Get[int](ctx, "total")
				if err != nil {
					return submitOut{}, err
				}
				rcpt, err := cairn.Run(ctx, "charge", func(_ cairn.RunContext) (string, error) {
					runCount.Add(1)
					return fmt.Sprintf("rcpt-%d", in.Amount), nil
				})
				if err != nil {
					return submitOut{}, err
				}
				if err := cairn.Sleep(ctx, 50*time.Millisecond); err != nil {
					return submitOut{}, err
				}
				next := total + in.Amount
				if err := cairn.Set(ctx, "total", next); err != nil {
					return submitOut{}, err
				}
				return submitOut{Receipt: rcpt, Total: next}, nil
			}),
			cairn.Exclusive("slow", func(_ cairn.ObjectContext, in slowIn) (slowOut, error) {
				select {
				case slowStarted <- struct{}{}:
				default:
				}
				<-releaseSlow
				return slowOut{Done: in.Tag}, nil
			}),
		)
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	done1 := make(chan error, 1)
	go func() {
		done1 <- cairn.ConnectWorker(ctx1, cairn.PullConfig{
			URL:            n.url,
			Pool:           "go-orders",
			APIKey:         adminKey,
			MaxConcurrency: 16,
			DrainTimeout:   5 * time.Second,
		}, makeObj(), cairn.Bidi(), cairn.IdentityKeys(kid), cairn.IdentityHosts("pull.go-orders"))
	}()

	if !within(10*time.Second, func() bool { return len(pullDeployments(t, n, "go-orders")) == 1 }) {
		t.Fatalf("pull deployment go-orders not registered:\n%s", n.log)
	}

	// Second replica with identical manifest reuses the same revision.
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	done2 := make(chan error, 1)
	connected2 := make(chan struct{}, 1)
	go func() {
		done2 <- cairn.ConnectWorker(ctx2, cairn.PullConfig{
			URL:            n.url,
			Pool:           "go-orders",
			APIKey:         adminKey,
			MaxConcurrency: 16,
			OnConnect: func(_ string, _ int) {
				select {
				case connected2 <- struct{}{}:
				default:
				}
			},
		}, makeObj(), cairn.Bidi(), cairn.IdentityKeys(kid), cairn.IdentityHosts("pull.go-orders"))
	}()
	select {
	case <-connected2:
	case <-time.After(10 * time.Second):
		t.Fatal("replica 2 did not connect")
	}
	time.Sleep(150 * time.Millisecond)
	if ids := pullDeployments(t, n, "go-orders"); len(ids) != 1 {
		t.Fatalf("expected 1 shared revision across 2 replicas, got %v", ids)
	}

	r1, err := client.Call[submitOut](context.Background(), n.api.Object("GoPullOrders", "o-1"), "submit", submitIn{Amount: 40})
	if err != nil {
		t.Fatalf("first submit failed: %v", err)
	}
	if r1.Receipt != "rcpt-40" || r1.Total != 40 {
		t.Fatalf("unexpected r1: %+v", r1)
	}
	r2, err := client.Call[submitOut](context.Background(), n.api.Object("GoPullOrders", "o-1"), "submit", submitIn{Amount: 60})
	if err != nil {
		t.Fatalf("second submit failed: %v", err)
	}
	if r2.Receipt != "rcpt-60" || r2.Total != 100 || runCount.Load() != 2 {
		t.Fatalf("unexpected r2: %+v (runCount=%d)", r2, runCount.Load())
	}

	// Stop replica 2, then verify replica 1 drains an in-flight turn on cancellation.
	cancel2()
	if err := <-done2; err != nil {
		t.Fatalf("replica 2 exit error: %v", err)
	}

	type slowRes struct {
		out slowOut
		err error
	}
	inflight := make(chan slowRes, 1)
	go func() {
		out, err := client.Call[slowOut](context.Background(), n.api.Object("GoPullOrders", "s-1"), "slow", slowIn{Tag: "drained"})
		inflight <- slowRes{out: out, err: err}
	}()
	select {
	case <-slowStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("slow handler did not start")
	}
	cancel1()
	time.Sleep(80 * time.Millisecond)
	close(releaseSlow)

	res := <-inflight
	if res.err != nil || res.out.Done != "drained" {
		t.Fatalf("in-flight drained call failed: out=%+v err=%v", res.out, res.err)
	}
	if err := <-done1; err != nil {
		t.Fatalf("replica 1 exit error: %v", err)
	}
}

func TestPullWorkerRequestResponseAndAuth(t *testing.T) {
	n := startNode(t)
	kid := identityKID(t, n)

	type stepsIn struct {
		N int `json:"n"`
	}
	type stepsOut struct {
		Acc int `json:"acc"`
	}

	svc := cairn.NewService("GoPullRR",
		cairn.Handler("steps", func(ctx cairn.Context, in stepsIn) (stepsOut, error) {
			acc := 0
			for i := 1; i <= in.N; i++ {
				val := i * 10
				got, err := cairn.Run(ctx, fmt.Sprintf("step-%d", i), func(_ cairn.RunContext) (int, error) {
					return val, nil
				})
				if err != nil {
					return stepsOut{}, err
				}
				acc += got
			}
			return stepsOut{Acc: acc}, nil
		}),
	)

	// 1. Fatal 401 on wrong API key.
	err := cairn.ConnectWorker(context.Background(), cairn.PullConfig{
		URL:    n.url,
		Pool:   "go-auth",
		APIKey: "cf_wrong_key_000000000000000000000000000000",
	}, svc, cairn.IdentityKeys(kid))
	var pe *cairn.PullError
	if !errors.As(err, &pe) || pe.Code != cairn.PullErrorRejected || pe.Status != http.StatusUnauthorized {
		t.Fatalf("expected 401 PullErrorRejected, got %v", err)
	}

	// 2. REQUEST_RESPONSE mode over pull tunnel with replay cache + Ed25519 identity.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- cairn.ConnectWorker(ctx, cairn.PullConfig{
			URL:    n.url,
			Pool:   "go-rr",
			APIKey: adminKey,
		}, svc, cairn.IdentityKeys(kid))
	}()
	if !within(10*time.Second, func() bool { return len(pullDeployments(t, n, "go-rr")) == 1 }) {
		t.Fatalf("pull deployment go-rr not registered:\n%s", n.log)
	}

	out, err := client.Call[stepsOut](context.Background(), n.api.Service("GoPullRR"), "steps", stepsIn{N: 4})
	if err != nil || out.Acc != 100 {
		t.Fatalf("GoPullRR.steps failed: out=%+v err=%v", out, err)
	}

	// 3. Activate=false registers a second revision without moving the catalog.
	svcV2 := cairn.NewService("GoPullRR",
		cairn.Handler("steps", func(_ cairn.Context, _ stepsIn) (stepsOut, error) {
			return stepsOut{Acc: 999}, nil
		}),
		cairn.Handler("extra", func(_ cairn.Context, _ struct{}) (string, error) {
			return "v2", nil
		}),
	)
	actFalse := false
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	done2 := make(chan error, 1)
	go func() {
		done2 <- cairn.ConnectWorker(ctx2, cairn.PullConfig{
			URL:      n.url,
			Pool:     "go-rr",
			APIKey:   adminKey,
			Activate: &actFalse,
		}, svcV2, cairn.IdentityKeys(kid))
	}()
	if !within(10*time.Second, func() bool { return len(pullDeployments(t, n, "go-rr")) == 2 }) {
		t.Fatalf("expected 2 revisions for go-rr, got %v", pullDeployments(t, n, "go-rr"))
	}
	out2, err := client.Call[stepsOut](context.Background(), n.api.Service("GoPullRR"), "steps", stepsIn{N: 2})
	if err != nil || out2.Acc != 30 {
		t.Fatalf("catalog should remain on v1 (30), got out=%+v err=%v", out2, err)
	}

	cancel2()
	cancel()
	<-done2
	<-done
}
