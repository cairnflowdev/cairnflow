// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

// QueueTarget is the target of a durable ingestion queue: service and handler, plus an
// optional default key for virtual objects or workflows.
type QueueTarget struct {
	Service string `json:"service"`
	Handler string `json:"handler"`
	Key     string `json:"key,omitempty"`
}

// QueueDefinition is the body of PUT [/scope/{scope}]/queues/{name}.
type QueueDefinition struct {
	Target          QueueTarget
	LimitKey        string
	RatePerSec      uint32
	Burst           uint32
	RateUnit        string // "invocations" (default) or "messages"
	BatchSize       uint32
	BatchWindow     time.Duration
	MaxInFlight     uint32
	MaxBacklogBytes uint64
	// Paused: when false/omitted on Put, preserves the existing pause state (and LastError)
	// on update (defaults to false on creation). Call Resume to explicitly unpause.
	Paused bool
	// DeadLetterQueue is an optional physical dead-letter queue in the same tenant (and scope)
	// receiving structured failure envelopes when a spawned invocation fails terminally.
	DeadLetterQueue string
	// OnFailure is an optional failure callback target invoked durably when a spawned
	// invocation fails terminally.
	OnFailure *QueueTarget
	// Debounce is an optional keyed trailing-edge debounce window (0 = off).
	Debounce time.Duration
	// DebounceMaxWait is an optional anti-starvation ceiling for debounced keys (0 = auto).
	DebounceMaxWait time.Duration
	// SingletonMode is an optional per-key singleton execution policy (scoped queues only):
	// "skip" or "cancel".
	SingletonMode string
}

type queueSpec struct {
	Target            QueueTarget  `json:"target"`
	LimitKey          string       `json:"limitKey,omitempty"`
	RatePerSec        uint32       `json:"ratePerSec,omitempty"`
	Burst             uint32       `json:"burst,omitempty"`
	RateUnit          string       `json:"rateUnit,omitempty"`
	BatchSize         uint32       `json:"batchSize,omitempty"`
	BatchWindowMs     int64        `json:"batchWindowMs,omitempty"`
	MaxInFlight       uint32       `json:"maxInFlight,omitempty"`
	MaxBacklogBytes   uint64       `json:"maxBacklogBytes,omitempty"`
	Paused            bool         `json:"paused,omitempty"`
	DeadLetterQueue   string       `json:"deadLetterQueue,omitempty"`
	OnFailure         *QueueTarget `json:"onFailure,omitempty"`
	DebounceMs        int64        `json:"debounceMs,omitempty"`
	DebounceMaxWaitMs int64        `json:"debounceMaxWaitMs,omitempty"`
	SingletonMode     string       `json:"singletonMode,omitempty"`
}

// Queue is a durable ingestion queue as returned by the server.
type Queue struct {
	Name                string       `json:"name"`
	ID                  string       `json:"id"`
	Scope               string       `json:"scope,omitempty"`
	Target              QueueTarget  `json:"target"`
	LimitKey            string       `json:"limitKey,omitempty"`
	RatePerSec          uint32       `json:"ratePerSec"`
	Burst               uint32       `json:"burst"`
	RateUnit            string       `json:"rateUnit"`
	BatchSize           uint32       `json:"batchSize"`
	BatchWindowMs       uint64       `json:"batchWindowMs"`
	MaxInFlight         uint32       `json:"maxInFlight"`
	MaxBacklogBytes     uint64       `json:"maxBacklogBytes"`
	Paused              bool         `json:"paused"`
	Deleting            bool         `json:"deleting"`
	TailSeq             uint64       `json:"tailSeq"`
	CursorSeq           uint64       `json:"cursorSeq"`
	Backlog             uint64       `json:"backlog"`
	InFlight            uint64       `json:"inFlight"`
	BacklogBytes        uint64       `json:"backlogBytes"`
	ChunkCount          uint64       `json:"chunkCount"`
	LastError           string       `json:"lastError,omitempty"`
	DeadLetterQueue     string       `json:"deadLetterQueue,omitempty"`
	OnFailure           *QueueTarget `json:"onFailure,omitempty"`
	DebounceMs          uint64       `json:"debounceMs,omitempty"`
	DebounceMaxWaitMs   uint64       `json:"debounceMaxWaitMs,omitempty"`
	SingletonMode       string       `json:"singletonMode,omitempty"`
	PendingDebounceKeys uint64       `json:"pendingDebounceKeys,omitempty"`
	CreatedAt           int64        `json:"createdAt"`
	UpdatedAt           int64        `json:"updatedAt"`
	Created             bool         `json:"created,omitempty"`
	Changed             bool         `json:"changed,omitempty"`
}

// QueueList is the answer of Queues.List.
type QueueList struct {
	Queues          []Queue  `json:"queues"`
	Partial         bool     `json:"partial"`
	Missing         []string `json:"missing"`
	MissingRanges   []int64  `json:"missingRanges"`
	TruncatedRanges []int64  `json:"truncatedRanges,omitempty"`
}

// QueueMessage is one item in POST [/scope/{scope}]/queues/{name}/messages.
type QueueMessage struct {
	Key              string            `json:"key,omitempty"`
	Headers          map[string]string `json:"headers,omitempty"`
	Body             any               `json:"body,omitempty"`
	BodyBase64       string            `json:"bodyBase64,omitempty"`
	EventTimestampMs uint64            `json:"eventTimestampMs,omitempty"`
}

// EnqueueOption configures Queues.Enqueue or QueueHandle.Enqueue.
// ScopeOption (InScope), IdempotencyKeyOption (IdempotencyKey), and MatchSeq implement it.
type EnqueueOption interface {
	applyEnqueue(*enqueueConfig)
}

type enqueueConfig struct {
	scope       string
	key         string
	given       bool
	matchSeq    uint64
	hasMatchSeq bool
}

type enqueueOption func(*enqueueConfig)

func (f enqueueOption) applyEnqueue(c *enqueueConfig) { f(c) }

// MatchSeq requires the queue's current tailSeq to equal seq (409 seq_mismatch otherwise).
func MatchSeq(seq uint64) EnqueueOption {
	return enqueueOption(func(c *enqueueConfig) {
		c.matchSeq = seq
		c.hasMatchSeq = true
	})
}

// EnqueueAck is the reply to POST [/scope/{scope}]/queues/{name}/messages.
type EnqueueAck struct {
	StartSeq     uint64 `json:"startSeq"`
	EndSeq       uint64 `json:"endSeq"`
	TailSeq      uint64 `json:"tailSeq"`
	Deduplicated bool   `json:"deduplicated"`
}

// QueueDeleteAck is the reply to DELETE [/scope/{scope}]/queues/{name}.
type QueueDeleteAck struct {
	Deleted  bool `json:"deleted"`
	Deleting bool `json:"deleting"`
}

// QueueAdvanceAck is the reply to POST [/scope/{scope}]/queues/{name}/advance.
type QueueAdvanceAck struct {
	Applied              bool    `json:"applied"`
	StartSeq             uint64  `json:"startSeq"`
	EndSeq               uint64  `json:"endSeq"`
	Count                uint64  `json:"count"`
	NextCursorChunkStart *uint64 `json:"nextCursorChunkStart"`
}

// Queues manages the durable ingestion queues of the key's tenant.
type Queues struct {
	c *Client
}

// Queues returns the durable ingestion queues client.
func (c *Client) Queues() Queues { return Queues{c: c} }

// Queue returns a handle to a single durable ingestion queue.
func (c *Client) Queue(name string, opts ...TargetOption) *QueueHandle {
	return &QueueHandle{q: Queues{c: c}, name: name, scope: targetConfigOf(opts).scope}
}

func queuesBase(scope string) string { return scopePrefix(scope) + "/queues" }

func queueOne(name, scope string) string { return queuesBase(scope) + "/" + enc(name) }

// Put creates or updates a durable ingestion queue (idempotent).
func (q Queues) Put(ctx context.Context, name string, def QueueDefinition, opts ...TargetOption) (*Queue, error) {
	spec := queueSpec{
		Target:            def.Target,
		LimitKey:          def.LimitKey,
		RatePerSec:        def.RatePerSec,
		Burst:             def.Burst,
		RateUnit:          def.RateUnit,
		BatchSize:         def.BatchSize,
		BatchWindowMs:     roundMs(def.BatchWindow),
		MaxInFlight:       def.MaxInFlight,
		MaxBacklogBytes:   def.MaxBacklogBytes,
		Paused:            def.Paused,
		DeadLetterQueue:   def.DeadLetterQueue,
		OnFailure:         def.OnFailure,
		DebounceMs:        roundMs(def.Debounce),
		DebounceMaxWaitMs: roundMs(def.DebounceMaxWait),
		SingletonMode:     def.SingletonMode,
	}
	var v Queue
	if err := q.c.doJSON(ctx, http.MethodPut, queueOne(name, targetConfigOf(opts).scope), spec, &v); err != nil {
		return nil, err
	}
	return &v, nil
}

// Get reads a queue; nil (and no error) when absent.
func (q Queues) Get(ctx context.Context, name string, opts ...TargetOption) (*Queue, error) {
	res, err := q.c.do(ctx, http.MethodGet, queueOne(name, targetConfigOf(opts).scope), nil)
	if err != nil {
		return nil, err
	}
	if res.status == http.StatusNotFound {
		return nil, nil
	}
	var v Queue
	if err := decodeJSON(res, &v); err != nil {
		return nil, err
	}
	return &v, nil
}

// Delete deletes a queue; nil (and no error) when absent.
func (q Queues) Delete(ctx context.Context, name string, opts ...TargetOption) (*QueueDeleteAck, error) {
	res, err := q.c.do(ctx, http.MethodDelete, queueOne(name, targetConfigOf(opts).scope), nil)
	if err != nil {
		return nil, err
	}
	if res.status == http.StatusNotFound {
		return nil, nil
	}
	var v QueueDeleteAck
	if err := decodeJSON(res, &v); err != nil {
		return nil, err
	}
	return &v, nil
}

// Pause pauses a queue.
func (q Queues) Pause(ctx context.Context, name string, opts ...TargetOption) (*Queue, error) {
	var v Queue
	if err := q.c.doJSON(ctx, http.MethodPost, queueOne(name, targetConfigOf(opts).scope)+"/pause", nil, &v); err != nil {
		return nil, err
	}
	return &v, nil
}

// Resume resumes a queue.
func (q Queues) Resume(ctx context.Context, name string, opts ...TargetOption) (*Queue, error) {
	var v Queue
	if err := q.c.doJSON(ctx, http.MethodPost, queueOne(name, targetConfigOf(opts).scope)+"/resume", nil, &v); err != nil {
		return nil, err
	}
	return &v, nil
}

// Enqueue appends a batch of messages to a queue. When no IdempotencyKey option is passed,
// a random key is generated once and kept across every retry attempt.
func (q Queues) Enqueue(ctx context.Context, name string, messages []QueueMessage, opts ...EnqueueOption) (*EnqueueAck, error) {
	o := &enqueueConfig{}
	for _, opt := range opts {
		if opt != nil {
			opt.applyEnqueue(o)
		}
	}
	key := o.key
	if !o.given {
		k, err := newKey()
		if err != nil {
			return nil, err
		}
		key = k
	}
	reqBody := struct {
		MatchSeq *uint64        `json:"matchSeq,omitempty"`
		Messages []QueueMessage `json:"messages"`
	}{
		Messages: messages,
	}
	if o.hasMatchSeq {
		seq := o.matchSeq
		reqBody.MatchSeq = &seq
	}
	raw, err := json.Marshal(reqBody)
	if err != nil {
		return nil, err
	}
	h := http.Header{}
	h.Set("Content-Type", "application/json")
	h.Set("Idempotency-Key", key)
	sent, err := q.c.send(ctx, http.MethodPost, queueOne(name, o.scope)+"/messages", raw, h)
	if err != nil {
		return nil, err
	}
	var v EnqueueAck
	if err := decodeJSON(sent.res, &v); err != nil {
		return nil, err
	}
	return &v, nil
}

// Advance inspects (apply=false) or skips past (apply=true) a missing/corrupt chunk at pastChunk.
func (q Queues) Advance(ctx context.Context, name string, pastChunk uint64, apply bool, opts ...TargetOption) (*QueueAdvanceAck, error) {
	body := struct {
		PastChunk uint64 `json:"pastChunk"`
		Apply     bool   `json:"apply"`
	}{
		PastChunk: pastChunk,
		Apply:     apply,
	}
	var v QueueAdvanceAck
	if err := q.c.doJSON(ctx, http.MethodPost, queueOne(name, targetConfigOf(opts).scope)+"/advance", body, &v); err != nil {
		return nil, err
	}
	return &v, nil
}

// List lists the queues of the tenant (in a scope, with InScope).
func (q Queues) List(ctx context.Context, opts ...TargetOption) (*QueueList, error) {
	var v QueueList
	if err := q.c.doJSON(ctx, http.MethodGet, queuesBase(targetConfigOf(opts).scope), nil, &v); err != nil {
		return nil, err
	}
	return &v, nil
}

// QueueHandle operates on a single durable ingestion queue.
type QueueHandle struct {
	q     Queues
	name  string
	scope string
}

func (h *QueueHandle) targetOpts() []TargetOption {
	if h.scope == "" {
		return nil
	}
	return []TargetOption{InScope(h.scope)}
}

// Enqueue appends messages to this queue.
func (h *QueueHandle) Enqueue(ctx context.Context, messages []QueueMessage, opts ...EnqueueOption) (*EnqueueAck, error) {
	if h.scope != "" {
		all := make([]EnqueueOption, 0, len(opts)+1)
		all = append(all, InScope(h.scope))
		all = append(all, opts...)
		opts = all
	}
	return h.q.Enqueue(ctx, h.name, messages, opts...)
}

// Get reads this queue; nil when absent.
func (h *QueueHandle) Get(ctx context.Context) (*Queue, error) {
	return h.q.Get(ctx, h.name, h.targetOpts()...)
}

// Pause pauses this queue.
func (h *QueueHandle) Pause(ctx context.Context) (*Queue, error) {
	return h.q.Pause(ctx, h.name, h.targetOpts()...)
}

// Resume resumes this queue.
func (h *QueueHandle) Resume(ctx context.Context) (*Queue, error) {
	return h.q.Resume(ctx, h.name, h.targetOpts()...)
}

// Delete deletes this queue; nil when absent.
func (h *QueueHandle) Delete(ctx context.Context) (*QueueDeleteAck, error) {
	return h.q.Delete(ctx, h.name, h.targetOpts()...)
}

// Advance inspects (apply=false) or skips past (apply=true) a missing/corrupt chunk.
func (h *QueueHandle) Advance(ctx context.Context, pastChunk uint64, apply bool) (*QueueAdvanceAck, error) {
	return h.q.Advance(ctx, h.name, pastChunk, apply, h.targetOpts()...)
}
