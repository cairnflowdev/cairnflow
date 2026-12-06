// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: BUSL-1.1
//
// Lightweight S3 API call counter reverse proxy for Cairnflow benchmarks.
// Preserves the incoming Host header so AWS SigV4 signatures remain valid.
// Query counts at GET /__counts (add ?reset=1 to zero counters atomically).
package main

import (
	"encoding/json"
	"flag"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
)

type stats struct {
	mu       sync.Mutex
	ops      map[string]uint64
	statuses map[int]uint64
	bytesIn  atomic.Uint64
	bytesOut atomic.Uint64
}

func newStats() *stats {
	return &stats{
		ops:      make(map[string]uint64),
		statuses: make(map[int]uint64),
	}
}

func classifyS3Op(r *http.Request) string {
	q := r.URL.Query()
	switch r.Method {
	case http.MethodGet:
		if q.Has("list-type") || q.Has("prefix") || q.Has("delimiter") || strings.Count(strings.Trim(r.URL.Path, "/"), "/") == 0 {
			return "ListObjectsV2"
		}
		return "GetObject"
	case http.MethodHead:
		return "HeadObject"
	case http.MethodPut:
		if q.Has("uploadId") && q.Has("partNumber") {
			return "UploadPart"
		}
		if r.Header.Get("X-Amz-Copy-Source") != "" {
			return "CopyObject"
		}
		return "PutObject"
	case http.MethodPost:
		if q.Has("uploads") {
			return "CreateMultipartUpload"
		}
		if q.Has("uploadId") {
			return "CompleteMultipartUpload"
		}
		if q.Has("delete") {
			return "DeleteObjects"
		}
		return "PostOther"
	case http.MethodDelete:
		if q.Has("uploadId") {
			return "AbortMultipartUpload"
		}
		return "DeleteObject"
	default:
		return r.Method
	}
}

func (s *stats) record(op string, status int, inBytes, outBytes uint64) {
	s.mu.Lock()
	s.ops[op]++
	s.statuses[status]++
	s.mu.Unlock()
	s.bytesIn.Add(inBytes)
	s.bytesOut.Add(outBytes)
}

func (s *stats) snapshot(reset bool) map[string]any {
	s.mu.Lock()
	opsCopy := make(map[string]uint64, len(s.ops))
	for k, v := range s.ops {
		opsCopy[k] = v
	}
	statusCopy := make(map[int]uint64, len(s.statuses))
	for k, v := range s.statuses {
		statusCopy[k] = v
	}
	var inB, outB uint64
	if reset {
		clear(s.ops)
		clear(s.statuses)
		inB = s.bytesIn.Swap(0)
		outB = s.bytesOut.Swap(0)
	} else {
		inB = s.bytesIn.Load()
		outB = s.bytesOut.Load()
	}
	s.mu.Unlock()
	return map[string]any{
		"ops":       opsCopy,
		"statuses":  statusCopy,
		"bytes_in":  inB,
		"bytes_out": outB,
	}
}

type countingReader struct {
	io.ReadCloser
	n uint64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	c.n += uint64(n)
	return n, err
}

type countingResponseWriter struct {
	http.ResponseWriter
	status int
	n      uint64
}

func (c *countingResponseWriter) WriteHeader(code int) {
	c.status = code
	c.ResponseWriter.WriteHeader(code)
}

func (c *countingResponseWriter) Write(p []byte) (int, error) {
	if c.status == 0 {
		c.status = http.StatusOK
	}
	n, err := c.ResponseWriter.Write(p)
	c.n += uint64(n)
	return n, err
}

func main() {
	listen := flag.String("listen", "127.0.0.1:9009", "address to listen on")
	upstream := flag.String("upstream", "http://127.0.0.1:8333", "upstream S3 endpoint URL")
	flag.Parse()

	target, err := url.Parse(*upstream)
	if err != nil {
		log.Fatalf("invalid upstream URL: %v", err)
	}
	st := newStats()
	proxy := httputil.NewSingleHostReverseProxy(target)
	origDirector := proxy.Director
	proxy.Director = func(req *http.Request) {
		origHost := req.Host
		origDirector(req)
		// Preserve incoming Host header so AWS SigV4 signatures remain valid.
		req.Host = origHost
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/__counts", func(w http.ResponseWriter, r *http.Request) {
		reset := r.URL.Query().Get("reset") == "1"
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(st.snapshot(reset))
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		op := classifyS3Op(r)
		cr := &countingReader{ReadCloser: r.Body}
		r.Body = cr
		cw := &countingResponseWriter{ResponseWriter: w}
		proxy.ServeHTTP(cw, r)
		status := cw.status
		if status == 0 {
			status = http.StatusOK
		}
		st.record(op, status, cr.n, cw.n)
	})

	log.Printf("s3-counter listening on %s -> %s", *listen, target)
	log.Fatal(http.ListenAndServe(*listen, mux))
}
