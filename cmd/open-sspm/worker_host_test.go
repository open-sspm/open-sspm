package main

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/open-sspm/open-sspm/internal/config"
	"github.com/open-sspm/open-sspm/internal/metrics"
)

type failingStartWorkerLane struct {
	startErr error
	onStart  func(context.Context, *workerHostRun) error
}

func (l failingStartWorkerLane) Name() string                       { return "test-lane" }
func (l failingStartWorkerLane) ValidateConfig(config.Config) error { return nil }
func (l failingStartWorkerLane) MetricsRefresh(*runtimeDependencies, config.Config) metrics.RefreshFunc {
	return nil
}
func (l failingStartWorkerLane) Start(ctx context.Context, run *workerHostRun, _ *runtimeDependencies, _ config.Config) error {
	if l.onStart != nil {
		if err := l.onStart(ctx, run); err != nil {
			return err
		}
	}
	return l.startErr
}

func TestWorkerHostCancelsAndWaitsGoroutinesWhenLaneStartFails(t *testing.T) {
	t.Parallel()

	wantErr := errors.New("lane start failed")
	var goroutineExited atomic.Bool
	started := make(chan struct{})

	err := runWorkerHostWithOptions(
		failingStartWorkerLane{
			startErr: wantErr,
			onStart: func(_ context.Context, run *workerHostRun) error {
				run.Go("partial-worker", false, func(ctx context.Context) error {
					close(started)
					<-ctx.Done()
					goroutineExited.Store(true)
					return nil
				})
				<-started
				return nil
			},
		},
		workerHostOptions{
			loadConfig: func() (config.Config, error) {
				return config.Config{MetricsAddr: "off"}, nil
			},
			openDeps: func(context.Context, config.Config) (*runtimeDependencies, error) {
				return &runtimeDependencies{}, nil
			},
			newContext: func() (context.Context, context.CancelFunc) {
				return context.WithCancel(context.Background())
			},
		},
	)
	if !errors.Is(err, wantErr) {
		t.Fatalf("runWorkerHostWithOptions() err = %v, want %v", err, wantErr)
	}
	if !goroutineExited.Load() {
		t.Fatal("expected started goroutine to be canceled and waited before runWorkerHostWithOptions returned")
	}
}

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
