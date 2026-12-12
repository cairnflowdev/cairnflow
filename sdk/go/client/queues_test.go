// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestQueuesCRUDHandleScopedAndAdvance(t *testing.T) {
	f := newFake(t, func(w http.ResponseWriter, r *http.Request, req seenRequest) {
		p := req.path()
		switch {
		case r.Method == http.MethodGet && strings.HasSuffix(p, "/queues/missing"):
			reply(w, 404, map[string]any{"error": "not found"})
		case r.Method == http.MethodDelete && strings.HasSuffix(p, "/queues/missing"):
			reply(w, 404, map[string]any{"error": "not found"})
		case r.Method == http.MethodDelete:
			reply(w, 200, map[string]any{"deleted": true, "deleting": false})
		case strings.HasSuffix(p, "/advance"):
			var body struct {
				Apply bool `json:"apply"`
			}
			_ = json.Unmarshal(req.Body, &body)
			next := uint64(40)
			reply(w, 200, QueueAdvanceAck{Applied: body.Apply, StartSeq: 0, EndSeq: 40, Count: 40, NextCursorChunkStart: &next})
		case strings.HasSuffix(p, "/messages"):
			reply(w, 200, EnqueueAck{StartSeq: 0, EndSeq: 2, TailSeq: 2, Deduplicated: false})
		case r.Method == http.MethodGet && (strings.HasSuffix(p, "/queues") || strings.HasSuffix(p, "/scope/s1/queues")):
			reply(w, 200, QueueList{Queues: []Queue{{Name: "ingest"}}, Missing: []string{}, MissingRanges: []int64{}})
		default:
			reply(w, 200, Queue{
				Name:              "ingest",
				RatePerSec:        100,
				BatchSize:         10,
				DeadLetterQueue:   "ingest-dlq",
				OnFailure:         &QueueTarget{Service: "Alerts", Handler: "onFailed", Key: "ops"},
				DebounceMs:        5000,
				DebounceMaxWaitMs: 20000,
				SingletonMode:     "skip",
			})
		}
	})
	c := newClient(t, f.URL)

	created, err := c.Queues().Put(bg, "ingest", QueueDefinition{
		Target:          QueueTarget{Service: "Worker", Handler: "run"},
		RatePerSec:      100,
		BatchSize:       10,
		BatchWindow:     500 * time.Millisecond,
		DeadLetterQueue: "ingest-dlq",
		OnFailure:       &QueueTarget{Service: "Alerts", Handler: "onFailed", Key: "ops"},
		Debounce:        5 * time.Second,
		DebounceMaxWait: 20 * time.Second,
		SingletonMode:   "skip",
	})
	if err != nil {
		t.Fatal(err)
	}
	if created.Name != "ingest" || created.DeadLetterQueue != "ingest-dlq" || created.OnFailure == nil || created.OnFailure.Handler != "onFailed" || created.DebounceMs != 5000 || created.SingletonMode != "skip" {
		t.Fatalf("got %+v", created)
	}
	var putBody map[string]any
	if err := json.Unmarshal(f.requests()[0].Body, &putBody); err != nil {
		t.Fatal(err)
	}
	if putBody["deadLetterQueue"] != "ingest-dlq" {
		t.Fatalf("deadLetterQueue = %v", putBody["deadLetterQueue"])
	}
	if putBody["debounceMs"] != float64(5000) || putBody["debounceMaxWaitMs"] != float64(20000) || putBody["singletonMode"] != "skip" {
		t.Fatalf("coalesce fields = %v", putBody)
	}
	onFail, _ := putBody["onFailure"].(map[string]any)
	if onFail["service"] != "Alerts" || onFail["handler"] != "onFailed" || onFail["key"] != "ops" {
		t.Fatalf("onFailure = %v", putBody["onFailure"])
	}

	if got, err := c.Queues().Get(bg, "missing"); err != nil || got != nil {
		t.Fatalf("missing get: got=%v err=%v", got, err)
	}
	if got, err := c.Queues().Delete(bg, "missing"); err != nil || got != nil {
		t.Fatalf("missing delete: got=%v err=%v", got, err)
	}

	qh := c.Queue("ingest", InScope("s1"))
	ack, err := qh.Enqueue(bg, []QueueMessage{
		{Key: "doc-1", Body: map[string]int{"a": 1}, EventTimestampMs: 1700000000000},
		{Body: map[string]int{"a": 2}},
	}, MatchSeq(0))
	if err != nil {
		t.Fatal(err)
	}
	if ack.EndSeq != 2 {
		t.Fatalf("endSeq=%d", ack.EndSeq)
	}
	reqs := f.requests()
	last := reqs[len(reqs)-1]
	if last.path() != "/scope/s1/queues/ingest/messages" {
		t.Fatalf("unexpected path %q", last.path())
	}
	if len(last.Header.Get("Idempotency-Key")) < 16 {
		t.Fatalf("missing auto Idempotency-Key: %q", last.Header.Get("Idempotency-Key"))
	}

	dry, err := qh.Advance(bg, 0, false)
	if err != nil || dry.Applied {
		t.Fatalf("dry advance: %+v %v", dry, err)
	}
	applied, err := qh.Advance(bg, 0, true)
	if err != nil || !applied.Applied {
		t.Fatalf("apply advance: %+v %v", applied, err)
	}
	if _, err := qh.Pause(bg); err != nil {
		t.Fatal(err)
	}
	if _, err := qh.Resume(bg); err != nil {
		t.Fatal(err)
	}
	del, err := qh.Delete(bg)
	if err != nil || del == nil || !del.Deleted {
		t.Fatalf("delete: %+v %v", del, err)
	}
	lst, err := c.Queues().List(bg, InScope("s1"))
	if err != nil || len(lst.Queues) != 1 {
		t.Fatalf("list: %+v %v", lst, err)
	}
}

func TestQueueEnqueue504RetryAnd429Semantics(t *testing.T) {
	origSleep := sleep
	sleep = func(ctx context.Context, _ time.Duration) error { return ctx.Err() }
	t.Cleanup(func() { sleep = origSleep })
	var enqCalls int
	var overloadedCalls int
	var bytesLimitCalls int
	var pauseCalls int
	f := newFake(t, func(w http.ResponseWriter, r *http.Request, req seenRequest) {
		p := req.path()
		switch {
		case strings.Contains(p, "/queues/timeout/messages"):
			enqCalls++
			if enqCalls == 1 {
				reply(w, 504, map[string]any{"error": "gateway timeout"})
				return
			}
			reply(w, 200, EnqueueAck{StartSeq: 0, EndSeq: 1, TailSeq: 1, Deduplicated: true})
		case strings.Contains(p, "/queues/timeout/pause"):
			pauseCalls++
			reply(w, 504, map[string]any{"error": "gateway timeout"})
		case strings.Contains(p, "/queues/full/messages"):
			bytesLimitCalls++
			reply(w, 429, map[string]any{"error": "backlog full", "code": "queue_bytes_limit"}, "Retry-After", "0")
		case strings.Contains(p, "/queues/busy/messages"):
			overloadedCalls++
			if overloadedCalls == 1 {
				reply(w, 429, map[string]any{"error": "saturated", "code": "queue_overloaded"}, "Retry-After", "0")
				return
			}
			reply(w, 200, EnqueueAck{StartSeq: 0, EndSeq: 1, TailSeq: 1, Deduplicated: false})
		}
	})
	c := newClient(t, f.URL, WithMaxAttempts(4))

	// 504 retries with same auto-generated Idempotency-Key.
	ack, err := c.Queue("timeout").Enqueue(bg, []QueueMessage{{Body: 1}})
	if err != nil || !ack.Deduplicated {
		t.Fatalf("504 retry failed: %+v %v", ack, err)
	}
	if enqCalls != 2 {
		t.Fatalf("expected 2 enqueue attempts, got %d", enqCalls)
	}
	reqs := f.requests()
	if reqs[0].Header.Get("Idempotency-Key") != reqs[1].Header.Get("Idempotency-Key") {
		t.Fatalf("idempotency key changed across 504 retry")
	}

	// Non-idempotent 504 (pause) does NOT retry.
	_, err = c.Queue("timeout").Pause(bg)
	var he *HTTPError
	if !errors.As(err, &he) || he.Status != 504 || pauseCalls != 1 {
		t.Fatalf("expected immediate 504 on pause (1 call), got err=%v calls=%d", err, pauseCalls)
	}

	// 429 queue_bytes_limit fails fast (1 attempt).
	_, err = c.Queue("full").Enqueue(bg, []QueueMessage{{Body: 1}})
	if !errors.As(err, &he) || he.Status != 429 || he.Code != "queue_bytes_limit" || bytesLimitCalls != 1 {
		t.Fatalf("expected fast 429 queue_bytes_limit (1 call), got err=%v calls=%d", err, bytesLimitCalls)
	}

	// 429 queue_overloaded retries honoring Retry-After.
	ack2, err := c.Queue("busy").Enqueue(bg, []QueueMessage{{Body: 1}})
	if err != nil || ack2.EndSeq != 1 || overloadedCalls != 2 {
		t.Fatalf("expected 429 queue_overloaded to retry (2 calls), got ack=%+v err=%v calls=%d", ack2, err, overloadedCalls)
	}
}
