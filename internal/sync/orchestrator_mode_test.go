package sync

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/identity"
)

type orchestratorTestLock struct {
	scopeKind string
	scopeName string
}

func (l orchestratorTestLock) ScopeKind() string { return l.scopeKind }
func (l orchestratorTestLock) ScopeName() string { return l.scopeName }
func (l orchestratorTestLock) StartHeartbeat(context.Context, func(error)) func() {
	return func() {}
}
func (l orchestratorTestLock) Release(context.Context) error { return nil }

type orchestratorTestLockManager struct{}

func (orchestratorTestLockManager) TryAcquire(_ context.Context, scopeKind, scopeName string) (Lock, bool, error) {
	return orchestratorTestLock{scopeKind: scopeKind, scopeName: scopeName}, true, nil
}

func (orchestratorTestLockManager) Acquire(_ context.Context, scopeKind, scopeName string) (Lock, error) {
	return orchestratorTestLock{scopeKind: scopeKind, scopeName: scopeName}, nil
}

type orchestratorCountingIntegration struct {
	runCount        int
	complianceCount int
	runErr          error
	kind            string
	name            string
	role            registry.IntegrationRole
}

func (i *orchestratorCountingIntegration) Kind() string {
	if i.kind == "" {
		return "okta"
	}
	return i.kind
}
func (i *orchestratorCountingIntegration) Name() string {
	if i.name == "" {
		return "example.okta.com"
	}
	return i.name
}
func (i *orchestratorCountingIntegration) Role() registry.IntegrationRole {
	if i.role == "" {
		return registry.RoleIdP
	}
	return i.role
}
func (i *orchestratorCountingIntegration) InitEvents() []registry.Event { return nil }
func (i *orchestratorCountingIntegration) Run(context.Context, *gen.Queries, *pgxpool.Pool, func(registry.Event), registry.RunMode) error {
	i.runCount++
	return i.runErr
}
func (i *orchestratorCountingIntegration) EvaluateCompliance(context.Context, *gen.Queries, *pgxpool.Pool, func(registry.Event)) error {
	i.complianceCount++
	return nil
}

func TestOrchestrator_PostProcessingByRunMode(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name           string
		mode           registry.RunMode
		wantCompliance int
		wantPostProc   bool
	}{
		{name: "discovery skips post-processing", mode: registry.RunModeDiscovery, wantCompliance: 0, wantPostProc: false},
		{name: "tail skips post-processing", mode: registry.RunModeTail, wantCompliance: 0, wantPostProc: false},
		{name: "full runs post-processing", mode: registry.RunModeFull, wantCompliance: 1, wantPostProc: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			orch := NewOrchestrator(&pgxpool.Pool{}, nil)
			orch.SetLockManager(orchestratorTestLockManager{})
			orch.SetRunMode(tc.mode)

			var identityCalled, globalCalled bool
			orch.identityFn = func(context.Context, *gen.Queries, []string, []string) (identity.Stats, error) {
				identityCalled = true
				return identity.Stats{}, nil
			}
			orch.globalEvalFn = func(context.Context, *gen.Queries, *pgxpool.Pool, string, bool, func(registry.Event)) error {
				globalCalled = true
				return nil
			}

			integration := &orchestratorCountingIntegration{}
			if err := orch.AddIntegration(integration); err != nil {
				t.Fatalf("AddIntegration() error = %v", err)
			}
			if err := orch.RunOnce(context.Background()); err != nil {
				t.Fatalf("RunOnce() error = %v", err)
			}
			if integration.runCount != 1 {
				t.Fatalf("runCount = %d, want 1", integration.runCount)
			}
			if integration.complianceCount != tc.wantCompliance {
				t.Fatalf("complianceCount = %d, want %d", integration.complianceCount, tc.wantCompliance)
			}
			if identityCalled != tc.wantPostProc || globalCalled != tc.wantPostProc {
				t.Fatalf("identityCalled=%v globalCalled=%v, want %v", identityCalled, globalCalled, tc.wantPostProc)
			}
		})
	}
}

func TestOrchestrator_GlobalComplianceOnIdentityFailure(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name           string
		globalEvalMode string
		wantRan        bool
		wantSkipped    bool
	}{
		{name: "strict skips global compliance", globalEvalMode: globalEvalModeStrict, wantRan: false, wantSkipped: true},
		{name: "best-effort runs global compliance", globalEvalMode: globalEvalModeBestEffort, wantRan: true, wantSkipped: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			orch := NewOrchestrator(&pgxpool.Pool{}, nil)
			orch.SetLockManager(orchestratorTestLockManager{})
			orch.SetRunMode(registry.RunModeFull)
			orch.SetGlobalEvalMode(tc.globalEvalMode)

			orch.identityFn = func(context.Context, *gen.Queries, []string, []string) (identity.Stats, error) {
				return identity.Stats{}, errors.New("identity exploded")
			}

			var globalRan, globalSkipped, receivedPrereqErrors bool
			var receivedMode string
			orch.globalEvalFn = func(_ context.Context, _ *gen.Queries, _ *pgxpool.Pool, mode string, hasPrerequisiteErrors bool, _ func(registry.Event)) error {
				receivedMode = mode
				receivedPrereqErrors = hasPrerequisiteErrors
				if mode == globalEvalModeStrict && hasPrerequisiteErrors {
					globalSkipped = true
					return nil
				}
				globalRan = true
				return nil
			}

			integration := &orchestratorCountingIntegration{}
			if err := orch.AddIntegration(integration); err != nil {
				t.Fatalf("AddIntegration() error = %v", err)
			}
			if err := orch.RunOnce(context.Background()); err == nil {
				t.Fatalf("RunOnce() error = nil, want identity error")
			}
			if integration.complianceCount != 1 {
				t.Fatalf("complianceCount = %d, want 1", integration.complianceCount)
			}
			if receivedMode != tc.globalEvalMode || !receivedPrereqErrors {
				t.Fatalf("globalEvalFn got mode=%q prereqErr=%v, want mode=%q prereqErr=true", receivedMode, receivedPrereqErrors, tc.globalEvalMode)
			}
			if globalRan != tc.wantRan || globalSkipped != tc.wantSkipped {
				t.Fatalf("globalRan=%v globalSkipped=%v, want ran=%v skipped=%v", globalRan, globalSkipped, tc.wantRan, tc.wantSkipped)
			}
		})
	}
}
