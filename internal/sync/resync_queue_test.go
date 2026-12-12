package sync

import (
	"context"
	"errors"
	"testing"

	"github.com/open-sspm/open-sspm/internal/connectors/registry"
)

type stubSyncJobStore struct {
	syncJobStore
	enqueueManualErr   error
	enqueueManualCalls int
	enqueueLane        string
	enqueueKind        string
	enqueueSource      string
}

type stubManualPlanner struct {
	err    error
	calls  int
	forced bool
	scope  TriggerRequest
}

func (p *stubManualPlanner) Prepare(ctx context.Context) error {
	p.calls++
	p.forced = IsForcedSync(ctx)
	if kind, name, ok := ConnectorScopeFromContext(ctx); ok {
		p.scope = TriggerRequest{ConnectorKind: kind, SourceName: name}
	}
	return p.err
}

func (s *stubSyncJobStore) EnqueueManualSyncJob(_ context.Context, lane, connectorKind, sourceName string) error {
	s.enqueueManualCalls++
	s.enqueueLane = lane
	s.enqueueKind = connectorKind
	s.enqueueSource = sourceName
	return s.enqueueManualErr
}

func TestResyncQueueRunner(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name             string
		mode             registry.RunMode
		ctx              context.Context
		enqueueErr       error
		planner          *stubManualPlanner
		wantErr          error
		wantEnqueueCalls int
		wantLane         string
		wantKind         string
		wantSource       string
		wantPlannerCalls int
		wantPlannerScope TriggerRequest
	}{
		{
			name:             "queues forced scoped work",
			mode:             registry.RunModeFull,
			ctx:              WithConnectorScope(context.Background(), " GitHub ", " Acme "),
			wantErr:          ErrSyncQueued,
			wantEnqueueCalls: 1,
			wantLane:         syncJobLaneFull,
			wantKind:         "github",
			wantSource:       "Acme",
		},
		{
			name:             "duplicate active job returns busy",
			mode:             registry.RunModeFull,
			ctx:              context.Background(),
			enqueueErr:       errActiveSyncJobExists,
			wantErr:          ErrSyncAlreadyRunning,
			wantEnqueueCalls: 1,
			wantLane:         syncJobLaneFull,
		},
		{
			name:             "duplicate pending job returns queued",
			mode:             registry.RunModeFull,
			ctx:              context.Background(),
			enqueueErr:       errPendingSyncJobExists,
			wantErr:          ErrSyncQueued,
			wantEnqueueCalls: 1,
			wantLane:         syncJobLaneFull,
		},
		{
			name:    "discovery unsupported scope returns no work",
			mode:    registry.RunModeDiscovery,
			ctx:     WithConnectorScope(context.Background(), "github", "acme"),
			wantErr: ErrNoConnectorsDue,
		},
		{
			name:             "discovery queues google workspace scope",
			mode:             registry.RunModeDiscovery,
			ctx:              WithConnectorScope(context.Background(), "google_workspace", "C0123"),
			wantErr:          ErrSyncQueued,
			wantEnqueueCalls: 1,
			wantLane:         syncJobLaneDiscovery,
			wantKind:         "google_workspace",
			wantSource:       "C0123",
		},
		{
			name:             "planner blocks no-work without enqueue",
			mode:             registry.RunModeDiscovery,
			ctx:              WithConnectorScope(context.Background(), "okta", "Acme"),
			planner:          &stubManualPlanner{err: ErrNoConnectorsDue},
			wantErr:          ErrNoConnectorsDue,
			wantPlannerCalls: 1,
			wantPlannerScope: TriggerRequest{ConnectorKind: "okta", SourceName: "Acme"},
		},
		{
			name:             "unscoped requests skip planner precheck",
			mode:             registry.RunModeFull,
			ctx:              context.Background(),
			planner:          &stubManualPlanner{err: errors.New("plan failed")},
			wantErr:          ErrSyncQueued,
			wantEnqueueCalls: 1,
			wantLane:         syncJobLaneFull,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store := &stubSyncJobStore{enqueueManualErr: tc.enqueueErr}
			var planner manualSyncPlanner
			if tc.planner != nil {
				planner = tc.planner
			}
			runner := NewResyncQueueRunnerWithPlanner(store, planner, tc.mode)

			err := runner.RunOnce(tc.ctx)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("RunOnce() err = %v, want %v", err, tc.wantErr)
			}
			if store.enqueueManualCalls != tc.wantEnqueueCalls {
				t.Fatalf("manual enqueue calls = %d, want %d", store.enqueueManualCalls, tc.wantEnqueueCalls)
			}
			if store.enqueueLane != tc.wantLane || store.enqueueKind != tc.wantKind || store.enqueueSource != tc.wantSource {
				t.Fatalf("stored job = lane=%q kind=%q source=%q, want %q/%q/%q",
					store.enqueueLane, store.enqueueKind, store.enqueueSource, tc.wantLane, tc.wantKind, tc.wantSource)
			}
			if tc.planner != nil {
				if tc.planner.calls != tc.wantPlannerCalls {
					t.Fatalf("planner calls = %d, want %d", tc.planner.calls, tc.wantPlannerCalls)
				}
				if tc.wantPlannerCalls > 0 {
					if !tc.planner.forced {
						t.Fatalf("expected planner context to be forced")
					}
					if tc.planner.scope != tc.wantPlannerScope {
						t.Fatalf("planner scope = %+v, want %+v", tc.planner.scope, tc.wantPlannerScope)
					}
				}
			}
		})
	}
}
