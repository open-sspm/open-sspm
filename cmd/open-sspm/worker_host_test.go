package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/open-sspm/open-sspm/internal/config"
	"github.com/open-sspm/open-sspm/internal/evaluator"
	"github.com/open-sspm/open-sspm/internal/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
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

func TestWorkerHostRunObserveLeaseLostIncrementsMetric(t *testing.T) {
	t.Parallel()

	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lane := "test-lease-lost-lane"
	run := newWorkerHostRun(runCtx, cancel, lane)

	before := testutil.ToFloat64(metrics.WorkerLaneLeaseLostTotal.WithLabelValues(lane))
	run.ObserveLeaseLost()
	after := testutil.ToFloat64(metrics.WorkerLaneLeaseLostTotal.WithLabelValues(lane))
	if after != before+1 {
		t.Fatalf("WorkerLaneLeaseLostTotal = %v, want %v", after, before+1)
	}
}

func TestObserveEvaluatorBatchResultUpdatesHostMetrics(t *testing.T) {
	t.Parallel()

	runCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lane := "test-evaluator-lane"
	run := newWorkerHostRun(runCtx, cancel, lane)

	beforeLeaseLost := testutil.ToFloat64(metrics.WorkerLaneLeaseLostTotal.WithLabelValues(lane))
	// Error path records partial lease losses without advancing last successful loop tick.
	observeEvaluatorBatchResult(run, evaluator.EventQueueProcessResult{
		Claimed:   2,
		LeaseLost: 1,
	}, errors.New("db unavailable"))
	if got := testutil.ToFloat64(metrics.WorkerLaneLastLoopTickTimestamp.WithLabelValues(lane)); got != 0 {
		t.Fatalf("WorkerLaneLastLoopTickTimestamp on error = %v, want 0", got)
	}
	if got := testutil.ToFloat64(metrics.WorkerLaneLeaseLostTotal.WithLabelValues(lane)); got != beforeLeaseLost+1 {
		t.Fatalf("WorkerLaneLeaseLostTotal on error = %v, want %v", got, beforeLeaseLost+1)
	}

	// Success path records lease losses and advances last successful loop tick.
	observeEvaluatorBatchResult(run, evaluator.EventQueueProcessResult{
		Claimed:   3,
		Processed: 1,
		LeaseLost: 2,
	}, nil)
	if got := testutil.ToFloat64(metrics.WorkerLaneLastLoopTickTimestamp.WithLabelValues(lane)); got <= 0 {
		t.Fatalf("WorkerLaneLastLoopTickTimestamp on success = %v, want > 0", got)
	}
	if got := testutil.ToFloat64(metrics.WorkerLaneLeaseLostTotal.WithLabelValues(lane)); got != beforeLeaseLost+3 {
		t.Fatalf("WorkerLaneLeaseLostTotal on success = %v, want %v", got, beforeLeaseLost+3)
	}
}

func TestWorkerClaimedByIncludesRuntimeIdentity(t *testing.T) {
	t.Setenv("HOSTNAME", "pod-1")

	got := workerClaimedBy(config.Config{}, "evaluator")
	wantSuffix := fmt.Sprintf("/evaluator/%d", os.Getpid())
	if !strings.HasPrefix(got, "pod-1/") || !strings.HasSuffix(got, wantSuffix) {
		t.Fatalf("claimed by = %q, want hostname/lane/pid", got)
	}

	got = workerClaimedBy(config.Config{SyncLockInstanceID: "instance-1"}, "evaluator")
	if !strings.HasPrefix(got, "instance-1/") || !strings.HasSuffix(got, wantSuffix) {
		t.Fatalf("claimed by with configured instance = %q, want configured instance/lane/pid", got)
	}
}
