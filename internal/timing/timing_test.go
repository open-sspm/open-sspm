package timing

import (
	"context"
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"
)

func TestExponentialBackoff(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		attempts int
		base     time.Duration
		max      time.Duration
		want     time.Duration
	}{
		{name: "zero base", attempts: 1, base: 0, max: time.Second, want: 0},
		{name: "negative base", attempts: 2, base: -time.Second, max: time.Second, want: 0},
		{name: "attempts less than one treated as one", attempts: 0, base: 200 * time.Millisecond, max: 5 * time.Second, want: 200 * time.Millisecond},
		{name: "first attempt", attempts: 1, base: 200 * time.Millisecond, max: 5 * time.Second, want: 200 * time.Millisecond},
		{name: "second attempt doubles", attempts: 2, base: 200 * time.Millisecond, max: 5 * time.Second, want: 400 * time.Millisecond},
		{name: "capped at max", attempts: 10, base: 200 * time.Millisecond, max: 5 * time.Second, want: 5 * time.Second},
		{name: "max smaller than base uses base", attempts: 1, base: 5 * time.Second, max: time.Second, want: 5 * time.Second},
		{name: "overflow safe", attempts: 100, base: time.Second, max: time.Duration(math.MaxInt64), want: time.Duration(math.MaxInt64)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := ExponentialBackoff(tc.attempts, tc.base, tc.max); got != tc.want {
				t.Fatalf("ExponentialBackoff(%d, %v, %v) = %v, want %v", tc.attempts, tc.base, tc.max, got, tc.want)
			}
		})
	}
}

func TestDurationSecondsCeil(t *testing.T) {
	t.Parallel()

	cases := []struct {
		in   time.Duration
		want int64
	}{
		{-time.Second, 0},
		{0, 0},
		{time.Nanosecond, 1},
		{999 * time.Millisecond, 1},
		{time.Second, 1},
		{time.Second + time.Nanosecond, 2},
		{90 * time.Second, 90},
	}

	for _, tc := range cases {
		if got := DurationSecondsCeil(tc.in); got != tc.want {
			t.Fatalf("DurationSecondsCeil(%v) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestLeaseHeartbeatInterval(t *testing.T) {
	t.Parallel()

	cases := []struct {
		lease        time.Duration
		defaultLease time.Duration
		want         time.Duration
	}{
		{0, 30 * time.Second, 15 * time.Second},
		{-time.Second, 30 * time.Second, 15 * time.Second},
		{0, 0, time.Second},
		{time.Second, 30 * time.Second, 500 * time.Millisecond},
		{5 * time.Minute, 30 * time.Second, time.Minute},
	}

	for _, tc := range cases {
		if got := LeaseHeartbeatInterval(tc.lease, tc.defaultLease); got != tc.want {
			t.Fatalf("LeaseHeartbeatInterval(%v, %v) = %v, want %v", tc.lease, tc.defaultLease, got, tc.want)
		}
	}
}

func TestContextCauseError(t *testing.T) {
	t.Parallel()

	if err := ContextCauseError(context.Background()); err != nil {
		t.Fatalf("ContextCauseError(Background) = %v, want nil", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := ContextCauseError(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("ContextCauseError(canceled) = %v, want context.Canceled", err)
	}

	sentinel := errors.New("lease lost")
	ctxCause, cancelCause := context.WithCancelCause(context.Background())
	cancelCause(sentinel)
	if err := ContextCauseError(ctxCause); !errors.Is(err, sentinel) {
		t.Fatalf("ContextCauseError(cause) = %v, want %v", err, sentinel)
	}
}

func TestStartLeaseHeartbeat_RenewsAndSignalsLoss(t *testing.T) {
	t.Parallel()

	sentinel := errors.New("lease expired")
	var calls atomic.Int32
	lostCh := make(chan error, 1)

	stop := StartLeaseHeartbeat(
		context.Background(),
		10*time.Millisecond,
		func(context.Context) error {
			if calls.Add(1) >= 2 {
				return sentinel
			}
			return nil
		},
		func(err error) {
			lostCh <- err
		},
	)
	defer stop()

	select {
	case err := <-lostCh:
		if !errors.Is(err, sentinel) {
			t.Fatalf("onLost err = %v, want %v", err, sentinel)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for lease loss callback")
	}
	if calls.Load() != 2 {
		t.Fatalf("renew calls = %d, want 2", calls.Load())
	}
}
