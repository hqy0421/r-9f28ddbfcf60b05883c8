package proxy

import (
	"sync/atomic"
	"testing"
	"time"

	config "github.com/go-kratos/gateway/api/gateway/config/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestStreamIdleWatchdogFiresWhenIdle(t *testing.T) {
	var fired atomic.Int32
	d := newStreamIdleWatchdog(20*time.Millisecond, func() {
		fired.Add(1)
	})
	defer d.stop()

	time.Sleep(60 * time.Millisecond)
	if got := fired.Load(); got != 1 {
		t.Fatalf("expected idle callback to fire once, got %d", got)
	}
}

func TestStreamIdleWatchdogRefreshedByActivity(t *testing.T) {
	var fired atomic.Int32
	d := newStreamIdleWatchdog(200*time.Millisecond, func() {
		fired.Add(1)
	})
	defer d.stop()

	// Steady activity keeps resetting the timer, so it must not fire even though
	// the total elapsed time exceeds the idle timeout.
	deadline := time.Now().Add(450 * time.Millisecond)
	for time.Now().Before(deadline) {
		d.refresh()
		time.Sleep(30 * time.Millisecond)
	}
	if got := fired.Load(); got != 0 {
		t.Fatalf("watchdog fired despite active traffic, got %d", got)
	}

	// Once activity stops, the timer eventually fires.
	time.Sleep(350 * time.Millisecond)
	if got := fired.Load(); got != 1 {
		t.Fatalf("expected one fire after activity stopped, got %d", got)
	}
}

func TestStreamIdleWatchdogStopSuppressesFire(t *testing.T) {
	var fired atomic.Int32
	d := newStreamIdleWatchdog(20*time.Millisecond, func() {
		fired.Add(1)
	})
	d.refresh()
	d.stop()
	// refresh after stop must not re-arm the timer.
	d.refresh()
	time.Sleep(50 * time.Millisecond)
	if got := fired.Load(); got != 0 {
		t.Fatalf("stopped watchdog should never fire, got %d", got)
	}
}

func TestStreamFinisherFirstReasonWins(t *testing.T) {
	var got atomic.Value
	f := newStreamFinisher(func(reason string) {
		got.Store(reason)
	})
	f.finish(StreamReasonIdleTimeout)
	f.finish(StreamReasonClientClosed)
	f.finish(StreamReasonCompleted)
	if !f.isReason(StreamReasonIdleTimeout) {
		t.Fatalf("expected reason %q, got %q", StreamReasonIdleTimeout, f.Reason)
	}
	if got.Load().(string) != StreamReasonIdleTimeout {
		t.Fatalf("teardown ran with wrong reason: %v", got.Load())
	}
}

func TestCalcStreamIdleTimeout(t *testing.T) {
	tests := []struct {
		name    string
		idle    *durationpb.Duration
		want    time.Duration
		enabled bool
	}{
		{name: "unset", idle: nil, want: 0, enabled: false},
		{name: "zero", idle: durationpb.New(0), want: 0, enabled: false},
		{name: "negative", idle: durationpb.New(-time.Second), want: 0, enabled: false},
		{name: "positive", idle: durationpb.New(30 * time.Second), want: 30 * time.Second, enabled: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ep := &config.Endpoint{Stream: true, IdleTimeout: tt.idle}
			got, ok := calcStreamIdleTimeout(ep)
			if ok != tt.enabled || got != tt.want {
				t.Fatalf("calcStreamIdleTimeout() = (%v, %v), want (%v, %v)", got, ok, tt.want, tt.enabled)
			}
		})
	}
}
