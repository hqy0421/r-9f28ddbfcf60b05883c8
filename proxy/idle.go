package proxy

import (
	"sync"
	"time"

	config "github.com/go-kratos/gateway/api/gateway/config/v1"
)

// Reasons describing why a proxied stream ended. They are kept stable so they
// can be used as metric label values and in log fields.
const (
	// StreamReasonIdleTimeout means the stream was closed because no valid
	// request or response message was observed within the configured idle timeout.
	StreamReasonIdleTimeout = "idle_timeout"
	// StreamReasonClientClosed means the client actively closed the stream.
	StreamReasonClientClosed = "client_closed"
	// StreamReasonCompleted means the stream finished without an idle timeout or
	// an explicit client cancellation.
	StreamReasonCompleted = "completed"
)

// calcStreamIdleTimeout returns the idle timeout configured for a stream endpoint.
// It reports false when no independent idle timeout is configured (or it is not
// positive), in which case the endpoint keeps its existing absolute timeout.
func calcStreamIdleTimeout(endpoint *config.Endpoint) (time.Duration, bool) {
	if endpoint.IdleTimeout == nil {
		return 0, false
	}
	timeout := endpoint.IdleTimeout.AsDuration()
	if timeout <= 0 {
		return 0, false
	}
	return timeout, true
}

// streamIdleWatchdog implements idle-based liveness for a single stream. It is
// (re)armed whenever a valid message flows in either direction. A stream that
// keeps exchanging messages keeps resetting the timer and may therefore run
// longer than the ordinary request timeout. When the timer elapses without a
// refresh, the onIdle callback fires exactly once.
type streamIdleWatchdog struct {
	timeout time.Duration
	timer   *time.Timer

	mu      sync.Mutex
	stopped bool
	onIdle  func()
}

func newStreamIdleWatchdog(timeout time.Duration, onIdle func()) *streamIdleWatchdog {
	d := &streamIdleWatchdog{
		timeout: timeout,
		onIdle:  onIdle,
	}
	d.timer = time.AfterFunc(timeout, d.fire)
	return d
}

func (d *streamIdleWatchdog) fire() {
	d.mu.Lock()
	if d.stopped {
		d.mu.Unlock()
		return
	}
	d.mu.Unlock()
	d.onIdle()
}

// refresh resets the idle timer. It must be called only when a valid message is
// observed. Calls after the watchdog has been stopped are ignored.
func (d *streamIdleWatchdog) refresh() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.stopped {
		return
	}
	d.timer.Reset(d.timeout)
}

// stop prevents any further timer firing. It is safe to call multiple times.
func (d *streamIdleWatchdog) stop() {
	d.mu.Lock()
	d.stopped = true
	d.mu.Unlock()
	d.timer.Stop()
}

// streamFinisher collapses the several ways a stream can end (idle timeout,
// client disconnect, normal completion) into a single teardown that runs once
// and remembers the winning reason.
type streamFinisher struct {
	once   sync.Once
	Reason string
	fn     func(reason string)
}

func newStreamFinisher(fn func(reason string)) *streamFinisher {
	return &streamFinisher{fn: fn}
}

// finish runs the teardown once. The reason of the first call wins; later calls
// are ignored.
func (s *streamFinisher) finish(reason string) {
	s.once.Do(func() {
		s.Reason = reason
		s.fn(reason)
	})
}

// isReason reports whether the stream already finished with the given reason.
func (s *streamFinisher) isReason(reason string) bool {
	return s.Reason == reason
}
