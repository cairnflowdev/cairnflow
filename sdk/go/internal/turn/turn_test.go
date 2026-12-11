// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

package turn

import (
	"testing"

	"github.com/cairnflowdev/cairnflow/sdk/go/internal/wire"
)

func TestNewParsesQueueHeadersAndCustomHeaders(t *testing.T) {
	input := wire.Input{
		Value: &wire.Value{Content: []byte(`{"id":1}`)},
		Headers: []wire.Header{
			{Key: "x-source", Value: "webhook"},
			{Key: queueHeader, Value: "enrich-docs"},
			{Key: queueSeqHeader, Value: "10..19"},
		},
	}
	entries := []wire.Frame{{
		Type:    wire.TypeInput,
		Payload: wire.Marshal(&input),
	}}

	tr, body := New(&wire.Start{ID: []byte("inv-1"), DebugID: "inv-1"}, entries, Config{Wire: 6})
	if string(body) != `{"id":1}` {
		t.Fatalf("body = %q, want JSON input", string(body))
	}
	info := tr.Info()
	if info.Headers["x-source"] != "webhook" {
		t.Fatalf("Headers[x-source] = %q, want webhook", info.Headers["x-source"])
	}
	if info.Queue == nil {
		t.Fatalf("Queue = nil, want parsed QueueMark")
	}
	if info.Queue.Name != "enrich-docs" || info.Queue.StartSeq != 10 || info.Queue.EndSeq != 19 {
		t.Fatalf("Queue = %+v, want {Name:enrich-docs StartSeq:10 EndSeq:19}", *info.Queue)
	}
}

func TestNewIgnoresMalformedQueueHeaders(t *testing.T) {
	cases := []struct {
		name    string
		headers []wire.Header
	}{
		{
			name:    "missing seq header",
			headers: []wire.Header{{Key: queueHeader, Value: "orders"}},
		},
		{
			name: "non-numeric seq",
			headers: []wire.Header{
				{Key: queueHeader, Value: "orders"},
				{Key: queueSeqHeader, Value: "abc..def"},
			},
		},
		{
			name: "reversed range",
			headers: []wire.Header{
				{Key: queueHeader, Value: "orders"},
				{Key: queueSeqHeader, Value: "20..10"},
			},
		},
		{
			name: "no range separator",
			headers: []wire.Header{
				{Key: queueHeader, Value: "orders"},
				{Key: queueSeqHeader, Value: "42"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			input := wire.Input{Headers: tc.headers}
			entries := []wire.Frame{{
				Type:    wire.TypeInput,
				Payload: wire.Marshal(&input),
			}}
			tr, _ := New(&wire.Start{ID: []byte("inv-bad"), DebugID: "inv-bad"}, entries, Config{Wire: 6})
			if tr.Info().Queue != nil {
				t.Fatalf("Queue = %+v, want nil for %s", *tr.Info().Queue, tc.name)
			}
		})
	}
}
