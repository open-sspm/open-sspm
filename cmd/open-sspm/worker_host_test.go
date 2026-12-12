package main

import (
	"context"
	"errors"
	"testing"
)

func TestWorkerHostRunCriticalGoroutineFailureIsObservable(t *testing.T) {
	t.Parallel()

	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	run := newWorkerHostRun(runCtx, cancel, "test-lane")
	wantErr := errors.New("boom")

	run.Go("consumer", true, func(context.Context) error {
		return wantErr
	})

	err := run.Wait()
	if !errors.Is(err, wantErr) {
		t.Fatalf("Wait() err = %v, want %v", err, wantErr)
	}
}

func TestWorkerHostRunExternalShutdownSuppressesLateComponentError(t *testing.T) {
	t.Parallel()

	runCtx, cancel := context.WithCancel(context.Background())
	run := newWorkerHostRun(runCtx, cancel, "test-lane")
	ready := make(chan struct{})

	run.Go("consumer", true, func(ctx context.Context) error {
		close(ready)
		<-ctx.Done()
		return errors.New("late failure")
	})
	<-ready
	cancel()

	if err := run.Wait(); err != nil {
		t.Fatalf("Wait() err = %v, want nil after external shutdown", err)
	}
}
