// Copyright (c) The Cairnflow Authors
// SPDX-License-Identifier: Apache-2.0

package cairn

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	randv2 "math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// PullSubprotocol is the WebSocket subprotocol negotiated with Cairnflow's
// `GET /workers/connect` endpoint (RFC 0009).
const PullSubprotocol = "cairnflow.pull.v1"

const (
	wsGUID              = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
	wsWriteChunk        = 64 << 10
	wsMaxFrameSize      = 256 << 10
	wsMaxMessageSize    = 1 << 20
	pullHealthyMin      = 5 * time.Second
	pullDefaultMaxConc  = 100
	pullDefaultMinBack  = 250 * time.Millisecond
	pullDefaultMaxBack  = 15 * time.Second
	pullDefaultDrain    = 30 * time.Second
	pullDefaultConnTime = 20 * time.Second
	pullPingReadIdle    = 20 * time.Second
	pullPingTimeout     = 10 * time.Second
	pullRejectBodyCap   = 64 << 10
)

// PullErrorCode classifies fatal pull-worker errors (not retried).
type PullErrorCode string

const (
	PullErrorInvalidConfig PullErrorCode = "INVALID_CONFIG"
	PullErrorRejected      PullErrorCode = "REJECTED"
)

// PullError is returned by [ConnectWorker] and [BuildWorkerWSURL] on fatal configuration
// errors or non-retryable server rejections (HTTP 400/401/403/404 or missing subprotocol).
type PullError struct {
	Code   PullErrorCode
	Status int
	Body   string
	Msg    string
}

func (e *PullError) Error() string {
	if e.Msg != "" {
		return e.Msg
	}
	if e.Status != 0 {
		return fmt.Sprintf("cairn: server rejected pull worker with HTTP %d: %s", e.Status, e.Body)
	}
	return fmt.Sprintf("cairn: pull worker error (%s)", e.Code)
}

// PullConfig configures an outbound pull-mode worker connecting to Cairnflow's
// `GET /workers/connect?pool=<Pool>` endpoint (RFC 0009).
type PullConfig struct {
	// URL is the Cairnflow server base URL (`http://`, `https://`, `ws://`, or `wss://`).
	URL string
	// Pool is the worker pool name (`pull://<Pool>`): 1..=128 ASCII chars in [A-Za-z0-9._-].
	Pool string
	// APIKey is sent as `Authorization: Bearer <APIKey>` when non-empty.
	APIKey string
	// Tenant is an optional `?tenant=` query parameter (for cluster-admin keys).
	Tenant string
	// Revision is an optional explicit deployment revision tag sent as `?revision=...`
	// on `/workers/connect`. Defaults to the `CAIRNFLOW_WORKER_REVISION` environment variable
	// when empty, allowing code-only rolling deploys to isolate in-flight invocations.
	Revision string
	// Activate controls whether a new manifest revision advances the tenant's catalog.
	// Nil defaults to true.
	Activate *bool
	// MaxConcurrency caps concurrent HTTP/2 streams on this worker (default 100).
	MaxConcurrency int
	// ReconnectMinBackoff is the initial reconnect delay after a transient error (default 250ms).
	ReconnectMinBackoff time.Duration
	// ReconnectMaxBackoff caps the exponential reconnect delay (default 15s).
	ReconnectMaxBackoff time.Duration
	// DrainTimeout bounds graceful HTTP/2 GOAWAY drain on context cancellation (default 30s).
	DrainTimeout time.Duration
	// ConnectTimeout bounds TCP/TLS dial + WebSocket 101 upgrade (default 20s).
	ConnectTimeout time.Duration
	// TLSConfig overrides TLS settings for `wss://` connections.
	TLSConfig *tls.Config
	// OnConnect is called each time a WebSocket tunnel is established.
	OnConnect func(wsURL string, attempt int)
	// OnDisconnect is called when a tunnel drops or a dial fails before reconnecting.
	OnDisconnect func(reason string, retryIn time.Duration)
}

func isValidPoolName(pool string) bool {
	if len(pool) == 0 || len(pool) > 128 {
		return false
	}
	for i := 0; i < len(pool); i++ {
		b := pool[i]
		ok := (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') ||
			b == '.' || b == '_' || b == '-'
		if !ok {
			return false
		}
	}
	return true
}

func validateAPIKey(apiKey string) error {
	for i := 0; i < len(apiKey); i++ {
		b := apiKey[i]
		// Reject CR, LF, NUL, whitespace, control characters, and non-ASCII bytes
		// so the key can never inject or split HTTP headers.
		if b < 0x21 || b >= 0x7f {
			return &PullError{
				Code: PullErrorInvalidConfig,
				Msg:  "cairn: api key must contain printable ASCII characters without whitespace or control bytes",
			}
		}
	}
	return nil
}

func hasControlOrSpace(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] <= 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

func hasHeaderToken(vals []string, want string) bool {
	for _, v := range vals {
		for _, tok := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(tok), want) {
				return true
			}
		}
	}
	return false
}

// BuildWorkerWSURL validates inputs and builds the `ws://` or `wss://` URL for
// `GET /workers/connect`.
func BuildWorkerWSURL(serverURL, pool string, activate bool, tenant string) (string, error) {
	return buildWorkerWSURL(serverURL, pool, activate, tenant, "")
}

func buildWorkerWSURL(serverURL, pool string, activate bool, tenant, revision string) (string, error) {
	if !isValidPoolName(pool) {
		return "", &PullError{
			Code: PullErrorInvalidConfig,
			Msg:  "cairn: pool name must be 1..=128 ASCII characters in [A-Za-z0-9._-]",
		}
	}
	rev := strings.TrimSpace(revision)
	if rev != "" && !isValidPoolName(rev) {
		return "", &PullError{
			Code: PullErrorInvalidConfig,
			Msg:  "cairn: revision must be 1..=128 ASCII characters in [A-Za-z0-9._-]",
		}
	}
	trimmedURL := strings.TrimSpace(serverURL)
	if hasControlOrSpace(trimmedURL) {
		return "", &PullError{
			Code: PullErrorInvalidConfig,
			Msg:  "cairn: server url must not contain whitespace or control characters",
		}
	}
	u, err := url.Parse(trimmedURL)
	if err != nil {
		return "", &PullError{
			Code: PullErrorInvalidConfig,
			Msg:  fmt.Sprintf("cairn: invalid server url: %v", err),
		}
	}
	if u.User != nil {
		return "", &PullError{
			Code: PullErrorInvalidConfig,
			Msg:  "cairn: server url must not contain userinfo",
		}
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return "", &PullError{
			Code: PullErrorInvalidConfig,
			Msg:  "cairn: server url must not contain a query string or fragment",
		}
	}
	switch u.Scheme {
	case "https", "wss":
		u.Scheme = "wss"
	case "http", "ws":
		u.Scheme = "ws"
	default:
		return "", &PullError{
			Code: PullErrorInvalidConfig,
			Msg:  fmt.Sprintf("cairn: server url scheme must be http, https, ws, or wss (got %q)", u.Scheme),
		}
	}
	if u.Hostname() == "" {
		return "", &PullError{
			Code: PullErrorInvalidConfig,
			Msg:  "cairn: server url is missing host",
		}
	}
	trimmed := strings.TrimRight(u.Path, "/")
	switch {
	case strings.HasSuffix(trimmed, "/workers/connect"):
		u.Path = trimmed
	case trimmed == "":
		u.Path = "/workers/connect"
	default:
		u.Path = trimmed + "/workers/connect"
	}
	q := url.Values{}
	q.Set("pool", pool)
	if !activate {
		q.Set("activate", "false")
	}
	if tenant != "" {
		q.Set("tenant", tenant)
	}
	if rev != "" {
		q.Set("revision", rev)
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// ConnectWorker connects the services configured by opts outbound to a Cairnflow runtime
// over HTTP/2-over-WebSocket (`cairnflow.pull.v1`, RFC 0009). It defaults to [Bidi]
// (`BIDI_STREAM`; pass [RequestResponse] in opts to override), reconnects automatically
// on transient disconnects, and drains in-flight turns via HTTP/2 GOAWAY when ctx is
// cancelled. Fatal configuration errors, HTTP 400/401/403/404 rejections, or fatal
// WebSocket close codes (4401/4403/4410) return a [*PullError].
func ConnectWorker(ctx context.Context, cfg PullConfig, opts ...ServeOption) error {
	withDefaults := make([]ServeOption, 0, len(opts)+1)
	withDefaults = append(withDefaults, Bidi())
	withDefaults = append(withDefaults, opts...)
	ep, err := newEndpoint(withDefaults)
	if err != nil {
		return err
	}
	activate := true
	if cfg.Activate != nil {
		activate = *cfg.Activate
	}
	rev := strings.TrimSpace(cfg.Revision)
	if rev == "" {
		rev = strings.TrimSpace(os.Getenv("CAIRNFLOW_WORKER_REVISION"))
	}
	wsURL, err := buildWorkerWSURL(cfg.URL, cfg.Pool, activate, cfg.Tenant, rev)
	if err != nil {
		return err
	}
	if err := validateAPIKey(cfg.APIKey); err != nil {
		return err
	}
	maxConc := cfg.MaxConcurrency
	if maxConc <= 0 {
		maxConc = pullDefaultMaxConc
	}
	minBack := cfg.ReconnectMinBackoff
	if minBack <= 0 {
		minBack = pullDefaultMinBack
	}
	maxBack := cfg.ReconnectMaxBackoff
	if maxBack <= 0 {
		maxBack = pullDefaultMaxBack
	}
	if maxBack < minBack {
		maxBack = minBack
	}
	drainTimeout := cfg.DrainTimeout
	if drainTimeout <= 0 {
		drainTimeout = pullDefaultDrain
	}
	connTimeout := cfg.ConnectTimeout
	if connTimeout <= 0 {
		connTimeout = pullDefaultConnTime
	}

	attempt := 0
	for {
		if ctx.Err() != nil {
			return nil
		}
		dialCtx, cancelDial := context.WithTimeout(ctx, connTimeout)
		conn, fatalErr, transientErr := dialPullWS(dialCtx, wsURL, cfg.APIKey, maxConc, cfg.TLSConfig)
		cancelDial()

		if fatalErr != nil {
			return fatalErr
		}
		if transientErr != nil {
			if ctx.Err() != nil {
				return nil
			}
			attempt++
			delay := pullReconnectDelay(attempt, minBack, maxBack)
			if cfg.OnDisconnect != nil {
				cfg.OnDisconnect(transientErr.Error(), delay)
			}
			if !sleepContext(ctx, delay) {
				return nil
			}
			continue
		}

		connectedAt := time.Now()
		if cfg.OnConnect != nil {
			cfg.OnConnect(wsURL, attempt)
		}

		reason := servePullConn(ctx, ep, conn, maxConc, drainTimeout)
		if closeCode, closeReason := conn.CloseStatus(); closeCode == 4401 || closeCode == 4403 || closeCode == 4410 {
			err := &PullError{
				Code:   PullErrorRejected,
				Status: int(closeCode),
				Body:   closeReason,
				Msg:    fmt.Sprintf("cairn: server closed pull worker with code %d: %s", closeCode, closeReason),
			}
			if cfg.OnDisconnect != nil {
				cfg.OnDisconnect(err.Error(), 0)
			}
			return err
		}
		if ctx.Err() != nil {
			if cfg.OnDisconnect != nil {
				cfg.OnDisconnect(reason, 0)
			}
			return nil
		}
		if time.Since(connectedAt) >= pullHealthyMin {
			attempt = 1
		} else {
			attempt++
		}
		delay := pullReconnectDelay(attempt, minBack, maxBack)
		if cfg.OnDisconnect != nil {
			cfg.OnDisconnect(reason, delay)
		}
		if !sleepContext(ctx, delay) {
			return nil
		}
	}
}

func pullReconnectDelay(attempt int, minBack, maxBack time.Duration) time.Duration {
	shift := attempt - 1
	if shift < 0 {
		shift = 0
	}
	if shift > 16 {
		shift = 16
	}
	exp := minBack << shift
	if exp <= 0 || exp > maxBack {
		exp = maxBack
	}
	half := exp / 2
	var jitter time.Duration
	if half > 0 {
		jitter = time.Duration(randv2.Int64N(int64(half)))
	}
	d := exp + jitter
	if d > maxBack {
		return maxBack
	}
	return d
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func servePullConn(
	ctx context.Context,
	ep *endpoint,
	conn *wsByteConn,
	maxConc int,
	drainTimeout time.Duration,
) string {
	var p http.Protocols
	p.SetUnencryptedHTTP2(true)

	srv := &http.Server{
		Handler:           ep,
		Protocols:         &p,
		ReadHeaderTimeout: 10 * time.Second,
		MaxHeaderBytes:    1 << 20,
		HTTP2: &http.HTTP2Config{
			MaxConcurrentStreams: maxConc,
			SendPingTimeout:      pullPingReadIdle,
			PingTimeout:          pullPingTimeout,
		},
	}
	ln := newOneShotListener(conn)

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(ln)
	}()

	select {
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), drainTimeout)
		defer cancel()
		if err := srv.Shutdown(shutCtx); err != nil {
			_ = srv.Close()
		}
		_ = conn.Close()
		<-serveDone
		return "context cancelled"
	case <-conn.Closed():
		_ = srv.Close()
		_ = conn.Close()
		_ = ln.Close()
		<-serveDone
		if err := conn.Err(); err != nil {
			return err.Error()
		}
		return "tunnel closed"
	case err := <-serveDone:
		_ = conn.Close()
		if err != nil {
			return err.Error()
		}
		return "server exited"
	}
}

// oneShotListener yields a single net.Conn to http.Server.Serve and then waits until
// that connection closes or the listener is closed.
type oneShotListener struct {
	conn     *wsByteConn
	accepted bool
	closed   chan struct{}
	once     sync.Once
}

func newOneShotListener(conn *wsByteConn) *oneShotListener {
	return &oneShotListener{
		conn:   conn,
		closed: make(chan struct{}),
	}
}

func (l *oneShotListener) Accept() (net.Conn, error) {
	if !l.accepted {
		l.accepted = true
		return l.conn, nil
	}
	select {
	case <-l.conn.Closed():
	case <-l.closed:
	}
	return nil, net.ErrClosed
}

func (l *oneShotListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *oneShotListener) Addr() net.Addr {
	return l.conn.LocalAddr()
}

// dialPullWS opens a TCP/TLS connection and performs the RFC 6455 HTTP/1.1 Upgrade
// handshake for cairnflow.pull.v1.
func dialPullWS(
	ctx context.Context,
	wsURL string,
	apiKey string,
	maxConcurrency int,
	tlsCfg *tls.Config,
) (*wsByteConn, error, error) {
	if err := validateAPIKey(apiKey); err != nil {
		return nil, err, nil
	}
	u, err := url.Parse(wsURL)
	if err != nil {
		return nil, &PullError{Code: PullErrorInvalidConfig, Msg: err.Error()}, nil
	}
	host := u.Host
	if u.Port() == "" {
		if u.Scheme == "wss" {
			host = net.JoinHostPort(u.Hostname(), "443")
		} else {
			host = net.JoinHostPort(u.Hostname(), "80")
		}
	}

	var raw net.Conn
	dialer := &net.Dialer{}
	if u.Scheme == "wss" {
		cfg := tlsCfg
		if cfg == nil {
			cfg = &tls.Config{
				ServerName: u.Hostname(),
				MinVersion: tls.VersionTLS12,
				NextProtos: []string{"http/1.1"},
			}
		} else {
			cfg = cfg.Clone()
			if cfg.ServerName == "" {
				cfg.ServerName = u.Hostname()
			}
			if cfg.MinVersion == 0 {
				cfg.MinVersion = tls.VersionTLS12
			}
			// Outer transport must negotiate HTTP/1.1 for RFC 6455 Upgrade.
			cfg.NextProtos = []string{"http/1.1"}
		}
		raw, err = (&tls.Dialer{NetDialer: dialer, Config: cfg}).DialContext(ctx, "tcp", host)
	} else {
		raw, err = dialer.DialContext(ctx, "tcp", host)
	}
	if err != nil {
		return nil, nil, err
	}
	if tcp, ok := raw.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}

	// Enforce both connect deadline and ctx cancellation across the upgrade handshake.
	if dl, ok := ctx.Deadline(); ok {
		_ = raw.SetDeadline(dl)
	}
	stopCancel := context.AfterFunc(ctx, func() {
		_ = raw.SetDeadline(time.Now())
	})
	defer stopCancel()

	var keyBytes [16]byte
	if _, err := io.ReadFull(rand.Reader, keyBytes[:]); err != nil {
		_ = raw.Close()
		return nil, nil, err
	}
	wsKey := base64.StdEncoding.EncodeToString(keyBytes[:])
	sum := sha1.Sum([]byte(wsKey + wsGUID))
	wantAccept := base64.StdEncoding.EncodeToString(sum[:])

	var reqBuf strings.Builder
	fmt.Fprintf(&reqBuf, "GET %s HTTP/1.1\r\n", u.RequestURI())
	fmt.Fprintf(&reqBuf, "Host: %s\r\n", u.Host)
	reqBuf.WriteString("Connection: Upgrade\r\n")
	reqBuf.WriteString("Upgrade: websocket\r\n")
	reqBuf.WriteString("Sec-WebSocket-Version: 13\r\n")
	fmt.Fprintf(&reqBuf, "Sec-WebSocket-Key: %s\r\n", wsKey)
	fmt.Fprintf(&reqBuf, "Sec-WebSocket-Protocol: %s\r\n", PullSubprotocol)
	fmt.Fprintf(&reqBuf, "x-cairn-max-concurrency: %d\r\n", maxConcurrency)
	if apiKey != "" {
		fmt.Fprintf(&reqBuf, "Authorization: Bearer %s\r\n", apiKey)
	}
	reqBuf.WriteString("\r\n")

	if _, err := io.WriteString(raw, reqBuf.String()); err != nil {
		_ = raw.Close()
		return nil, nil, err
	}

	br := bufio.NewReaderSize(raw, 32<<10)
	dummyReq := &http.Request{Method: http.MethodGet, URL: u}
	resp, err := http.ReadResponse(br, dummyReq)
	if err != nil {
		_ = raw.Close()
		return nil, nil, err
	}

	if resp.StatusCode != http.StatusSwitchingProtocols {
		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, pullRejectBodyCap))
		_ = resp.Body.Close()
		_ = raw.Close()
		body := string(bodyBytes)
		switch resp.StatusCode {
		case http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
			return nil, &PullError{
				Code:   PullErrorRejected,
				Status: resp.StatusCode,
				Body:   body,
			}, nil
		default:
			return nil, nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, body)
		}
	}

	if !strings.EqualFold(strings.TrimSpace(resp.Header.Get("Upgrade")), "websocket") ||
		!hasHeaderToken(resp.Header.Values("Connection"), "upgrade") {
		_ = raw.Close()
		return nil, &PullError{
			Code:   PullErrorRejected,
			Status: resp.StatusCode,
			Msg:    "cairn: server returned invalid WebSocket Upgrade/Connection headers",
		}, nil
	}
	if strings.TrimSpace(resp.Header.Get("Sec-WebSocket-Accept")) != wantAccept {
		_ = raw.Close()
		return nil, &PullError{
			Code:   PullErrorRejected,
			Status: resp.StatusCode,
			Msg:    "cairn: server returned invalid Sec-WebSocket-Accept",
		}, nil
	}
	if proto := strings.TrimSpace(resp.Header.Get("Sec-WebSocket-Protocol")); proto != PullSubprotocol {
		_ = raw.Close()
		return nil, &PullError{
			Code:   PullErrorRejected,
			Status: resp.StatusCode,
			Msg:    fmt.Sprintf("cairn: server did not negotiate subprotocol %s (got %q)", PullSubprotocol, proto),
		}, nil
	}

	// Detach handshake cancellation before clearing the deadline for the long-lived tunnel.
	if !stopCancel() || ctx.Err() != nil {
		_ = raw.Close()
		return nil, nil, ctx.Err()
	}
	_ = raw.SetDeadline(time.Time{})
	return newWSByteConn(raw, br), nil, nil
}

// wsByteConn adapts an upgraded RFC 6455 client WebSocket into a byte-stream net.Conn
// carrying raw HTTP/2 bytes inside WebSocket Binary frames (RFC 0009 §3.2).
type wsByteConn struct {
	raw net.Conn
	br  *bufio.Reader

	readMu   sync.Mutex
	pending  []byte
	fragKind byte // 0=none, 1=text, 2=binary
	fragLen  int

	writeMu   sync.Mutex
	closeSent bool
	pongBusy  atomic.Bool

	closedOnce  sync.Once
	closedCh    chan struct{}
	errMu       sync.Mutex
	firstErr    error
	closeCode   uint16
	closeReason string
}

func newWSByteConn(raw net.Conn, br *bufio.Reader) *wsByteConn {
	return &wsByteConn{
		raw:      raw,
		br:       br,
		closedCh: make(chan struct{}),
	}
}

func (c *wsByteConn) Closed() <-chan struct{} { return c.closedCh }

func (c *wsByteConn) CloseStatus() (uint16, string) {
	c.errMu.Lock()
	defer c.errMu.Unlock()
	return c.closeCode, c.closeReason
}

func (c *wsByteConn) Err() error {
	c.errMu.Lock()
	defer c.errMu.Unlock()
	return c.firstErr
}

func (c *wsByteConn) markClosed(err error) {
	if err != nil {
		c.errMu.Lock()
		if c.firstErr == nil {
			c.firstErr = err
		}
		c.errMu.Unlock()
	}
	c.closedOnce.Do(func() { close(c.closedCh) })
}

func (c *wsByteConn) writeFrameLocked(opcode byte, payload []byte) error {
	n := len(payload)
	var hdr [14]byte
	hdr[0] = 0x80 | (opcode & 0x0f) // FIN=1
	hLen := 2
	switch {
	case n < 126:
		hdr[1] = 0x80 | byte(n)
	case n <= 0xffff:
		hdr[1] = 0x80 | 126
		binary.BigEndian.PutUint16(hdr[2:4], uint16(n))
		hLen = 4
	default:
		hdr[1] = 0x80 | 127
		binary.BigEndian.PutUint64(hdr[2:10], uint64(n))
		hLen = 10
	}
	var mask [4]byte
	if _, err := io.ReadFull(rand.Reader, mask[:]); err != nil {
		return err
	}
	copy(hdr[hLen:hLen+4], mask[:])
	hLen += 4

	buf := make([]byte, hLen+n)
	copy(buf[:hLen], hdr[:hLen])
	for i := 0; i < n; i++ {
		buf[hLen+i] = payload[i] ^ mask[i&3]
	}
	_, err := c.raw.Write(buf)
	return err
}

// trySendClose sends a single RFC 6455 Close frame without ever blocking on a
// stalled Write() or full TCP send buffer.
func (c *wsByteConn) trySendClose(code uint16) {
	if !c.writeMu.TryLock() {
		return
	}
	defer c.writeMu.Unlock()
	if c.closeSent {
		return
	}
	c.closeSent = true
	_ = c.raw.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
	var body [2]byte
	binary.BigEndian.PutUint16(body[:], code)
	_ = c.writeFrameLocked(0x8, body[:])
	_ = c.raw.SetWriteDeadline(time.Time{})
}

// sendPong answers a server Ping off the reader goroutine (at most one Pong in flight)
// so a full TCP send buffer cannot deadlock Read() against Write().
func (c *wsByteConn) sendPong(payload []byte) {
	if !c.pongBusy.CompareAndSwap(false, true) {
		return
	}
	data := append([]byte(nil), payload...)
	go func() {
		defer c.pongBusy.Store(false)
		c.writeMu.Lock()
		defer c.writeMu.Unlock()
		if c.closeSent {
			return
		}
		_ = c.raw.SetWriteDeadline(time.Now().Add(time.Second))
		_ = c.writeFrameLocked(0xa, data)
		_ = c.raw.SetWriteDeadline(time.Time{})
	}()
}

func (c *wsByteConn) failProtocol(code uint16, err error) error {
	c.trySendClose(code)
	_ = c.raw.Close()
	c.markClosed(err)
	return err
}

func (c *wsByteConn) Read(p []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()

	for len(c.pending) == 0 {
		var hdr [2]byte
		if _, err := io.ReadFull(c.br, hdr[:]); err != nil {
			c.markClosed(err)
			return 0, err
		}
		fin := (hdr[0] & 0x80) != 0
		rsv := hdr[0] & 0x70
		opcode := hdr[0] & 0x0f
		masked := (hdr[1] & 0x80) != 0
		if rsv != 0 {
			return 0, c.failProtocol(1002, errors.New("cairn: unexpected RSV bits in WebSocket frame"))
		}
		if masked {
			// RFC 6455 §5.1: a server MUST NOT mask frames sent to a client.
			return 0, c.failProtocol(1002, errors.New("cairn: server sent masked WebSocket frame"))
		}

		length := int(hdr[1] & 0x7f)
		switch length {
		case 126:
			var ext [2]byte
			if _, err := io.ReadFull(c.br, ext[:]); err != nil {
				c.markClosed(err)
				return 0, err
			}
			length = int(binary.BigEndian.Uint16(ext[:]))
		case 127:
			var ext [8]byte
			if _, err := io.ReadFull(c.br, ext[:]); err != nil {
				c.markClosed(err)
				return 0, err
			}
			u64 := binary.BigEndian.Uint64(ext[:])
			if u64 > wsMaxFrameSize {
				return 0, c.failProtocol(1009, errors.New("cairn: WebSocket frame exceeds max size"))
			}
			length = int(u64)
		}
		if length > wsMaxFrameSize {
			return 0, c.failProtocol(1009, errors.New("cairn: WebSocket frame exceeds max size"))
		}

		payload := make([]byte, length)
		if length > 0 {
			if _, err := io.ReadFull(c.br, payload); err != nil {
				c.markClosed(err)
				return 0, err
			}
		}

		if opcode >= 0x8 {
			if !fin || length > 125 {
				return 0, c.failProtocol(1002, errors.New("cairn: invalid WebSocket control frame"))
			}
			switch opcode {
			case 0x8: // Close
				if length == 1 {
					return 0, c.failProtocol(1002, errors.New("cairn: invalid 1-byte WebSocket close frame"))
				}
				if length >= 2 {
					code := binary.BigEndian.Uint16(payload[:2])
					reason := string(payload[2:])
					c.errMu.Lock()
					if c.closeCode == 0 {
						c.closeCode = code
						c.closeReason = reason
					}
					c.errMu.Unlock()
				}
				c.trySendClose(1000)
				_ = c.raw.Close()
				c.markClosed(io.EOF)
				return 0, io.EOF
			case 0x9: // Ping -> Pong
				c.sendPong(payload)
			case 0xa: // Pong
			default:
				return 0, c.failProtocol(1002, fmt.Errorf("cairn: unknown WebSocket control opcode %d", opcode))
			}
			continue
		}

		switch opcode {
		case 0x2: // Binary
			if c.fragKind != 0 {
				return 0, c.failProtocol(1002, errors.New("cairn: unexpected binary frame during fragmented message"))
			}
			if !fin {
				c.fragKind = 2
				c.fragLen = length
			}
			if length > 0 {
				c.pending = payload
			}
		case 0x1: // Text (ignored per RFC 0009)
			if c.fragKind != 0 {
				return 0, c.failProtocol(1002, errors.New("cairn: unexpected text frame during fragmented message"))
			}
			if !fin {
				c.fragKind = 1
				c.fragLen = length
			}
		case 0x0: // Continuation
			if c.fragKind == 0 {
				return 0, c.failProtocol(1002, errors.New("cairn: unexpected continuation frame"))
			}
			c.fragLen += length
			if c.fragLen > wsMaxMessageSize {
				return 0, c.failProtocol(1009, errors.New("cairn: fragmented WebSocket message exceeds max size"))
			}
			if c.fragKind == 2 && length > 0 {
				c.pending = payload
			}
			if fin {
				c.fragKind = 0
				c.fragLen = 0
			}
		default:
			return 0, c.failProtocol(1002, fmt.Errorf("cairn: unknown WebSocket data opcode %d", opcode))
		}
	}

	n := copy(p, c.pending)
	c.pending = c.pending[n:]
	if len(c.pending) == 0 {
		c.pending = nil
	}
	return n, nil
}

func (c *wsByteConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closeSent {
		return 0, net.ErrClosed
	}
	written := 0
	for written < len(p) {
		end := min(written+wsWriteChunk, len(p))
		if err := c.writeFrameLocked(0x2, p[written:end]); err != nil {
			c.markClosed(err)
			return written, err
		}
		written = end
	}
	return written, nil
}

func (c *wsByteConn) Close() error {
	c.trySendClose(1000)
	err := c.raw.Close()
	c.markClosed(nil)
	return err
}

func (c *wsByteConn) LocalAddr() net.Addr                { return c.raw.LocalAddr() }
func (c *wsByteConn) RemoteAddr() net.Addr               { return c.raw.RemoteAddr() }
func (c *wsByteConn) SetDeadline(t time.Time) error      { return c.raw.SetDeadline(t) }
func (c *wsByteConn) SetReadDeadline(t time.Time) error  { return c.raw.SetReadDeadline(t) }
func (c *wsByteConn) SetWriteDeadline(t time.Time) error { return c.raw.SetWriteDeadline(t) }
