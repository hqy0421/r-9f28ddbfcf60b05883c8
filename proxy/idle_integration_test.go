package proxy

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	config "github.com/go-kratos/gateway/api/gateway/config/v1"
	"github.com/go-kratos/gateway/client"
	"github.com/go-kratos/gateway/middleware"
	"github.com/go-kratos/gateway/middleware/logging"
	"google.golang.org/protobuf/types/known/durationpb"
)

// recordingObserver captures stream close reasons while delegating every other
// metric call to a no-op.
type recordingObserver struct {
	mu      sync.Mutex
	reasons []string
}

func (r *recordingObserver) HandleRetry(*http.Request, http.Header, string)       {}
func (r *recordingObserver) HandleRequest(*http.Request, http.Header, int, error) {}
func (r *recordingObserver) HandleSentBytes(*http.Request, int64)                 {}
func (r *recordingObserver) HandleReceivedBytes(*http.Request, int64)             {}
func (r *recordingObserver) HandleLatency(*http.Request, time.Duration)           {}
func (r *recordingObserver) HandleStreamClose(_ *http.Request, reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reasons = append(r.reasons, reason)
}

func (r *recordingObserver) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.reasons))
	copy(out, r.reasons)
	return out
}

func (r *recordingObserver) hasReason(want string) bool {
	for _, got := range r.snapshot() {
		if got == want {
			return true
		}
	}
	return false
}

// observableAdapter turns a recordingObserver into an Observable that hands the
// same observer instance to every endpoint.
type observableAdapter struct{ observer *recordingObserver }

func (a *observableAdapter) Observe(*config.Endpoint) Observer { return a.observer }

// blockingBody blocks Read until Close is called; once released it returns EOF.
// closeCount lets a test assert the watchdog released the upstream connection.
type blockingBody struct {
	permit    chan struct{}
	closeOnce sync.Once
	mu        sync.Mutex
	closeCnt  int
}

func newBlockingBody() *blockingBody {
	return &blockingBody{permit: make(chan struct{})}
}

func (b *blockingBody) Read(p []byte) (int, error) {
	<-b.permit
	return 0, io.EOF
}

func (b *blockingBody) Close() error {
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.closeCnt++
		b.mu.Unlock()
		close(b.permit)
	})
	return nil
}

func (b *blockingBody) closeCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closeCnt
}

// pulseBody emits a valid chunk at a steady cadence for a number of reads, then
// returns EOF. Every successful read is observed by the proxy as a valid
// downstream message and therefore refreshes the idle timer.
type pulseBody struct {
	interval time.Duration
	pulses   int
	chunk    []byte
}

func (b *pulseBody) Read(p []byte) (int, error) {
	if b.pulses <= 0 {
		return 0, io.EOF
	}
	time.Sleep(b.interval)
	b.pulses--
	n := copy(p, b.chunk)
	return n, nil
}

func (b *pulseBody) Close() error { return nil }

type streamProxyHarness struct {
	proxy    *Proxy
	observer *recordingObserver
	body     *blockingBody
}

func newStreamProxyHarness(t *testing.T, idle *durationpb.Duration, timeout time.Duration) *streamProxyHarness {
	t.Helper()
	body := newBlockingBody()
	observer := &recordingObserver{}
	gw := &config.Gateway{
		Name: "stream-test",
		Endpoints: []*config.Endpoint{{
			Protocol:    config.Protocol_HTTP,
			Path:        "/stream",
			Method:      "GET",
			Stream:      true,
			Timeout:     durationpb.New(timeout),
			IdleTimeout: idle,
		}},
	}
	clientFactory := func(*client.BuildContext, *config.Endpoint) (client.Client, error) {
		return RoundTripperCloserFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, ProtoMajor: 1, ProtoMinor: 1, Body: body}, nil
		}), nil
	}
	middlewareFactory := func(c *config.Middleware) (middleware.MiddlewareV2, error) {
		return logging.Middleware(c)
	}
	p, err := New(clientFactory, middlewareFactory, WithObservable(&observableAdapter{observer}))
	if err != nil {
		t.Fatal(err)
	}
	p.Update(client.NewBuildContext(gw), gw)
	return &streamProxyHarness{proxy: p, observer: observer, body: body}
}

func serveAsync(p *Proxy, w http.ResponseWriter, req *http.Request) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		p.ServeHTTP(w, req)
		close(done)
	}()
	return done
}

// A silent stream is torn down after the idle timeout even though its absolute
// request timeout is much longer, and both ends are released.
func TestStreamIdleTimeoutClosesIdleStream(t *testing.T) {
	h := newStreamProxyHarness(t, durationpb.New(80*time.Millisecond), 10*time.Second)
	req := httptest.NewRequest("GET", "/stream", bytes.NewBufferString("hello"))
	w := newResponseWriter()

	done := serveAsync(h.proxy, w, req)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("proxy did not return after idle timeout")
	}
	if !h.observer.hasReason(StreamReasonIdleTimeout) {
		t.Fatalf("expected reason %q, got %v", StreamReasonIdleTimeout, h.observer.snapshot())
	}
	if h.body.closeCount() == 0 {
		t.Fatal("expected upstream stream body to be closed on idle timeout")
	}
}

// A stream that keeps exchanging valid messages is never reaped by the idle
// timer and outlives the ordinary request timeout configured on the endpoint.
func TestStreamIdleTimeoutKeepsActiveStreamAlive(t *testing.T) {
	const idle = 60 * time.Millisecond
	observer := &recordingObserver{}
	gw := &config.Gateway{
		Name: "stream-active",
		Endpoints: []*config.Endpoint{{
			Protocol:    config.Protocol_HTTP,
			Path:        "/stream",
			Method:      "GET",
			Stream:      true,
			Timeout:     durationpb.New(40 * time.Millisecond),
			IdleTimeout: durationpb.New(idle),
		}},
	}
	// 20 pulses every 20ms keeps the stream active for ~400ms, well beyond the
	// 40ms absolute timeout and the 60ms idle window.
	upstream := &pulseBody{interval: 20 * time.Millisecond, pulses: 20, chunk: []byte("ping")}
	clientFactory := func(*client.BuildContext, *config.Endpoint) (client.Client, error) {
		return RoundTripperCloserFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, ProtoMajor: 1, ProtoMinor: 1, Body: upstream}, nil
		}), nil
	}
	middlewareFactory := func(c *config.Middleware) (middleware.MiddlewareV2, error) {
		return logging.Middleware(c)
	}
	p, err := New(clientFactory, middlewareFactory, WithObservable(&observableAdapter{observer}))
	if err != nil {
		t.Fatal(err)
	}
	p.Update(client.NewBuildContext(gw), gw)

	start := time.Now()
	req := httptest.NewRequest("GET", "/stream", bytes.NewBufferString("hello"))
	w := newResponseWriter()
	done := serveAsync(p, w, req)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("proxy did not return after the stream completed")
	}
	if elapsed := time.Since(start); elapsed < 300*time.Millisecond {
		t.Fatalf("stream ended too early (%v); expected activity to keep it alive", elapsed)
	}
	if observer.hasReason(StreamReasonIdleTimeout) {
		t.Fatalf("active stream must not be closed as idle: %v", observer.snapshot())
	}
}

// When the client actively disconnects, the recorded reason is client_closed
// rather than idle_timeout.
func TestStreamClientCloseIsDistinguished(t *testing.T) {
	h := newStreamProxyHarness(t, durationpb.New(5*time.Second), 10*time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest("GET", "/stream", bytes.NewBufferString("hello")).WithContext(ctx)
	w := newResponseWriter()

	done := serveAsync(h.proxy, w, req)
	// Give the stream a moment to establish, then the client goes away.
	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("proxy did not return after client disconnect")
	}
	if !h.observer.hasReason(StreamReasonClientClosed) {
		t.Fatalf("expected reason %q, got %v", StreamReasonClientClosed, h.observer.snapshot())
	}
	if h.observer.hasReason(StreamReasonIdleTimeout) {
		t.Fatalf("client disconnect must not be reported as idle: %v", h.observer.snapshot())
	}
}

// A stream endpoint without an idle timeout retains the absolute timeout: once
// the request deadline elapses, the stream is closed and never reports an idle
// reason.
func TestStreamWithoutIdleTimeoutKeepsAbsoluteTimeout(t *testing.T) {
	h := newStreamProxyHarness(t, nil, 80*time.Millisecond)
	req := httptest.NewRequest("GET", "/stream", bytes.NewBufferString("hello"))
	w := newResponseWriter()

	done := serveAsync(h.proxy, w, req)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("proxy did not return after absolute timeout")
	}
	if h.observer.hasReason(StreamReasonIdleTimeout) {
		t.Fatalf("stream without idle timeout must never report idle: %v", h.observer.snapshot())
	}
}
