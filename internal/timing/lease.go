package timing

import (
	"context"
	"errors"
	"time"
)

// StartLeaseHeartbeat periodically invokes renew at interval until ctx is
// canceled or renew returns an error, in which case onLost is invoked once.
func StartLeaseHeartbeat(ctx context.Context, interval time.Duration, renew func(context.Context) error, onLost func(error)) func() {
	if renew == nil || interval <= 0 {
		return func() {}
	}
	hbCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
			}
			timeout := max(interval, time.Second)
			renewCtx, renewCancel := context.WithTimeout(hbCtx, timeout)
			err := renew(renewCtx)
			renewCancel()
			if hbCtx.Err() != nil {
				return
			}
			if err != nil {
				if onLost != nil {
					onLost(err)
				}
				return
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

// LeaseHeartbeatInterval returns half of lease (falling back to defaultLease
// when lease <= 0, or 1s if still <= 0), capped at 1m.
func LeaseHeartbeatInterval(lease, defaultLease time.Duration) time.Duration {
	if lease <= 0 {
		lease = defaultLease
	}
	interval := lease / 2
	if interval <= 0 {
		interval = time.Second
	}
	if interval > time.Minute {
		return time.Minute
	}
	return interval
}

// ContextCauseError returns context.Cause(ctx) when ctx is canceled with a
// non-context.Canceled cause, or ctx.Err() otherwise.
func ContextCauseError(ctx context.Context) error {
	if err := ctx.Err(); err == nil {
		return nil
	}
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause
	}
	return ctx.Err()
}
