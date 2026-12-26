package sync

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db"
)

type capturingRunner struct {
	err      error
	calls    int
	forced   bool
	scope    TriggerRequest
	resource string
}

func (r *capturingRunner) RunOnce(ctx context.Context) error {
	r.calls++
	r.forced = IsForcedSync(ctx)
	if kind, name, ok := ConnectorScopeFromContext(ctx); ok {
		r.scope = TriggerRequest{ConnectorKind: kind, SourceName: name}
	}
	if resource, ok := registry.ResourceScopeFromContext(ctx); ok {
		r.resource = resource
	}
	return r.err
}

type cancelAwareRunner struct {
	started chan struct{}
}

func (r *cancelAwareRunner) RunOnce(ctx context.Context) error {
	if r.started != nil {
		close(r.started)
	}
	<-ctx.Done()
	return ctx.Err()
}

type noopLockManager struct{ LockManager }

type consumerStoreStub struct {
	syncJobStore

	runningJob syncJobRecord
	runningOK  bool
	runningErr error

	manualSuccessCalls []pgtype.UUID
	manualFailureCalls []string
	schedSuccessCalls  []pgtype.UUID
	schedFailureCalls  []scheduledFailureCall

	requeueCalls []string
	claimCalls   []string
	onClaim      func()

	renewStarted chan struct{}
	renewCtxErr  chan error

	manualSuccessOK bool
	manualFailureOK bool
	schedSuccessOK  bool
	schedFailureOK  bool
}

type scheduledFailureCall struct {
	lastError       string
	nextAvailableAt time.Time
}

func (s *consumerStoreStub) RequeueStaleSyncJobsByLane(_ context.Context, lane string) (int64, error) {
	s.requeueCalls = append(s.requeueCalls, lane)
	return 0, nil
}

func (s *consumerStoreStub) ClaimNextSyncJobByLane(_ context.Context, lane, _ string, _ int64) (syncJobRecord, bool, error) {
	s.claimCalls = append(s.claimCalls, lane)
	if s.onClaim != nil {
		s.onClaim()
	}
	return syncJobRecord{}, false, nil
}

func (s *consumerStoreStub) RenewSyncJobLease(ctx context.Context, _ pgtype.UUID, _ string, _ int64) (bool, error) {
	if s.renewStarted != nil {
		select {
		case s.renewStarted <- struct{}{}:
		default:
		}
	}
	if s.renewCtxErr != nil {
		<-ctx.Done()
		s.renewCtxErr <- ctx.Err()
		return false, ctx.Err()
	}
	return true, nil
}

func (s *consumerStoreStub) MarkSyncJobRunning(_ context.Context, _ pgtype.UUID, _ string) (syncJobRecord, bool, error) {
	return s.runningJob, s.runningOK, s.runningErr
}

func (s *consumerStoreStub) CompleteManualSyncJobSuccess(_ context.Context, jobID pgtype.UUID, _ string) (bool, error) {
	s.manualSuccessCalls = append(s.manualSuccessCalls, jobID)
	return s.manualSuccessOK, nil
}

func (s *consumerStoreStub) CompleteManualSyncJobFailure(_ context.Context, _ pgtype.UUID, _ string, lastError string) (bool, error) {
	s.manualFailureCalls = append(s.manualFailureCalls, lastError)
	return s.manualFailureOK, nil
}

func (s *consumerStoreStub) CompleteScheduledSyncJobSuccess(_ context.Context, jobID pgtype.UUID, _ string) (bool, error) {
	s.schedSuccessCalls = append(s.schedSuccessCalls, jobID)
	return s.schedSuccessOK, nil
}

func (s *consumerStoreStub) CompleteScheduledSyncJobFailure(_ context.Context, _ pgtype.UUID, _ string, lastError string, nextAvailableAt time.Time) (bool, error) {
	s.schedFailureCalls = append(s.schedFailureCalls, scheduledFailureCall{
		lastError:       lastError,
		nextAvailableAt: nextAvailableAt,
	})
	return s.schedFailureOK, nil
}

func TestSyncJobConsumer_ProcessJob(t *testing.T) {
	t.Parallel()

	manualFailErr := errors.New("sync failed")
	schedFailErr := errors.New("scheduled failed")

	cases := []struct {
		name              string
		mode              registry.RunMode
		runningJob        syncJobRecord
		runnerErr         error
		retryBaseDelay    time.Duration
		retryMaxDelay     time.Duration
		wantErr           error
		wantForced        bool
		wantScope         TriggerRequest
		wantResource      string
		wantManualSuccess bool
		wantManualFailure string
		wantSchedSuccess  bool
		wantSchedFailure  string
		wantBackoff       time.Duration
	}{
		{
			name: "manual job marks success with forced scope",
			mode: registry.RunModeFull,
			runningJob: syncJobRecord{
				Lane:          syncJobLaneFull,
				TriggerKind:   syncJobTriggerKindManual,
				ConnectorKind: "github",
				SourceName:    "Acme",
			},
			wantForced:        true,
			wantScope:         TriggerRequest{ConnectorKind: "github", SourceName: "Acme"},
			wantManualSuccess: true,
		},
		{
			name: "manual job marks failure",
			mode: registry.RunModeDiscovery,
			runningJob: syncJobRecord{
				Lane:        syncJobLaneDiscovery,
				TriggerKind: syncJobTriggerKindManual,
			},
			runnerErr:         manualFailErr,
			wantErr:           manualFailErr,
			wantForced:        true,
			wantManualFailure: manualFailErr.Error(),
		},
		{
			name: "manual job treats no-work as success",
			mode: registry.RunModeDiscovery,
			runningJob: syncJobRecord{
				Lane:        syncJobLaneDiscovery,
				TriggerKind: syncJobTriggerKindManual,
			},
			runnerErr:         ErrNoConnectorsDue,
			wantForced:        true,
			wantManualSuccess: true,
		},
		{
			name: "scheduled job skips without forced mode",
			mode: registry.RunModeFull,
			runningJob: syncJobRecord{
				Lane:        syncJobLaneFull,
				TriggerKind: syncJobTriggerKindScheduled,
			},
			runnerErr:        ErrNoConnectorsDue,
			wantForced:       false,
			wantSchedSuccess: true,
		},
		{
			name: "tail job passes forced resource scope",
			mode: registry.RunModeTail,
			runningJob: syncJobRecord{
				Lane:          syncJobLaneTail,
				TriggerKind:   syncJobTriggerKindScheduled,
				ConnectorKind: "okta",
				SourceName:    "dev-123.okta.com",
				Resource:      "system_log",
			},
			wantForced:       true,
			wantScope:        TriggerRequest{ConnectorKind: "okta", SourceName: "dev-123.okta.com"},
			wantResource:     "system_log",
			wantSchedSuccess: true,
		},
		{
			name: "scheduled job requeues failure with backoff",
			mode: registry.RunModeFull,
			runningJob: syncJobRecord{
				Lane:         syncJobLaneFull,
				TriggerKind:  syncJobTriggerKindScheduled,
				AttemptCount: 3,
			},
			runnerErr:        schedFailErr,
			retryBaseDelay:   time.Second,
			retryMaxDelay:    10 * time.Second,
			wantErr:          schedFailErr,
			wantSchedFailure: schedFailErr.Error(),
			wantBackoff:      4 * time.Second,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			jobID := db.UUIDFromGoogle(uuid.New())
			running := tc.runningJob
			running.ID = jobID
			store := &consumerStoreStub{
				runningJob:      running,
				runningOK:       true,
				manualSuccessOK: true,
				manualFailureOK: true,
				schedSuccessOK:  true,
				schedFailureOK:  true,
			}
			runner := &capturingRunner{err: tc.runnerErr}
			consumer := NewSyncJobConsumer(store, noopLockManager{}, runner, SyncJobConsumerConfig{
				Mode:              tc.mode,
				HeartbeatInterval: time.Hour,
				LeaseTTL:          time.Minute,
				ClaimedBy:         "claimant",
				RetryBaseDelay:    tc.retryBaseDelay,
				RetryMaxDelay:     tc.retryMaxDelay,
			})

			before := time.Now()
			err := consumer.processJob(context.Background(), syncJobRecord{ID: jobID, Lane: running.Lane})
			after := time.Now()

			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("processJob() err = %v, want nil", err)
				}
			} else if !errors.Is(err, tc.wantErr) {
				t.Fatalf("processJob() err = %v, want %v", err, tc.wantErr)
			}
			if runner.calls != 1 || runner.forced != tc.wantForced || runner.scope != tc.wantScope || runner.resource != tc.wantResource {
				t.Fatalf("runner = {calls:%d forced:%v scope:%+v resource:%q}, want calls=1 forced=%v scope=%+v resource=%q",
					runner.calls, runner.forced, runner.scope, runner.resource, tc.wantForced, tc.wantScope, tc.wantResource)
			}

			if tc.wantManualSuccess {
				if len(store.manualSuccessCalls) != 1 || store.manualSuccessCalls[0] != jobID {
					t.Fatalf("manual success calls = %#v, want [%v]", store.manualSuccessCalls, jobID)
				}
			} else if len(store.manualSuccessCalls) != 0 {
				t.Fatalf("manual success calls = %#v, want none", store.manualSuccessCalls)
			}
			if tc.wantManualFailure != "" {
				if len(store.manualFailureCalls) != 1 || store.manualFailureCalls[0] != tc.wantManualFailure {
					t.Fatalf("manual failure calls = %#v, want [%q]", store.manualFailureCalls, tc.wantManualFailure)
				}
			} else if len(store.manualFailureCalls) != 0 {
				t.Fatalf("manual failure calls = %#v, want none", store.manualFailureCalls)
			}
			if tc.wantSchedSuccess {
				if len(store.schedSuccessCalls) != 1 || store.schedSuccessCalls[0] != jobID {
					t.Fatalf("scheduled success calls = %#v, want [%v]", store.schedSuccessCalls, jobID)
				}
			} else if len(store.schedSuccessCalls) != 0 {
				t.Fatalf("scheduled success calls = %#v, want none", store.schedSuccessCalls)
			}
			if tc.wantSchedFailure != "" {
				if len(store.schedFailureCalls) != 1 || store.schedFailureCalls[0].lastError != tc.wantSchedFailure {
					t.Fatalf("scheduled failure calls = %#v, want lastError=%q", store.schedFailureCalls, tc.wantSchedFailure)
				}
				got := store.schedFailureCalls[0].nextAvailableAt
				if got.Before(before.Add(tc.wantBackoff)) || got.After(after.Add(tc.wantBackoff)) {
					t.Fatalf("nextAvailableAt = %v, want about %v after now", got, tc.wantBackoff)
				}
			} else if len(store.schedFailureCalls) != 0 {
				t.Fatalf("scheduled failure calls = %#v, want none", store.schedFailureCalls)
			}
		})
	}
}

func TestSyncJobConsumer_ProcessJobLeavesCanceledJobRecoverable(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := &consumerStoreStub{
		runningJob: syncJobRecord{
			ID:          db.UUIDFromGoogle(uuid.New()),
			Lane:        syncJobLaneFull,
			TriggerKind: syncJobTriggerKindManual,
		},
		runningOK:       true,
		manualSuccessOK: true,
		manualFailureOK: true,
	}
	runner := &cancelAwareRunner{started: make(chan struct{})}
	consumer := NewSyncJobConsumer(store, noopLockManager{}, runner, SyncJobConsumerConfig{
		Mode:              registry.RunModeFull,
		HeartbeatInterval: time.Hour,
		LeaseTTL:          time.Minute,
		ClaimedBy:         "claimant",
	})
	job := syncJobRecord{ID: db.UUIDFromGoogle(uuid.New()), Lane: syncJobLaneFull}

	done := make(chan error, 1)
	go func() {
		done <- consumer.processJob(ctx, job)
	}()

	<-runner.started
	cancel()

	err := <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("processJob() err = %v, want context.Canceled", err)
	}
	if len(store.manualSuccessCalls) != 0 || len(store.manualFailureCalls) != 0 {
		t.Fatalf("completion calls = success:%d failure:%d, want none", len(store.manualSuccessCalls), len(store.manualFailureCalls))
	}
}

func TestSyncJobConsumer_HeartbeatRenewalCancelsWithParent(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := &consumerStoreStub{
		renewStarted: make(chan struct{}, 1),
		renewCtxErr:  make(chan error, 1),
	}
	consumer := NewSyncJobConsumer(store, noopLockManager{}, &capturingRunner{}, SyncJobConsumerConfig{
		Mode:              registry.RunModeFull,
		HeartbeatInterval: 10 * time.Millisecond,
		LeaseTTL:          time.Minute,
		ClaimedBy:         "claimant",
	})
	lostCh := make(chan error, 1)
	stopHeartbeat := consumer.startHeartbeat(ctx, syncJobRecord{ID: db.UUIDFromGoogle(uuid.New())}, func(err error) {
		lostCh <- err
	})
	defer stopHeartbeat()

	select {
	case <-store.renewStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for heartbeat renewal")
	}

	cancel()

	select {
	case err := <-store.renewCtxErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("renewal context error = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for renewal context cancellation")
	}

	select {
	case err := <-lostCh:
		t.Fatalf("heartbeat reported canceled renewal as lease loss: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestSyncJobConsumer_ConsumeLoopUsesLaneSpecificClaims(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := &consumerStoreStub{onClaim: cancel}
	consumer := NewSyncJobConsumer(store, noopLockManager{}, &capturingRunner{}, SyncJobConsumerConfig{
		Mode:         registry.RunModeFull,
		PollInterval: time.Millisecond,
		LeaseTTL:     time.Minute,
		ClaimedBy:    "claimant",
	})

	if err := consumer.consumeLoop(ctx); err != nil {
		t.Fatalf("consumeLoop() err = %v", err)
	}
	if len(store.requeueCalls) == 0 || store.requeueCalls[0] != syncJobLaneFull {
		t.Fatalf("requeue calls = %#v, want [%s]", store.requeueCalls, syncJobLaneFull)
	}
	if len(store.claimCalls) == 0 || store.claimCalls[0] != syncJobLaneFull {
		t.Fatalf("claim calls = %#v, want [%s]", store.claimCalls, syncJobLaneFull)
	}
}
