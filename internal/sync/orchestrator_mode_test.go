package sync

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/connectors/okta"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/identity"
	"github.com/open-sspm/open-sspm/internal/testdb"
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
	}{
		{name: "strict passes mode and prerequisite errors", globalEvalMode: globalEvalModeStrict},
		{name: "best-effort passes mode and prerequisite errors", globalEvalMode: globalEvalModeBestEffort},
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

			var receivedPrereqErrors bool
			var receivedMode string
			orch.globalEvalFn = func(_ context.Context, _ *gen.Queries, _ *pgxpool.Pool, mode string, hasPrerequisiteErrors bool, _ func(registry.Event)) error {
				receivedMode = mode
				receivedPrereqErrors = hasPrerequisiteErrors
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
		})
	}
}

func TestRunGlobalComplianceEvaluations_StrictSkipGuard(t *testing.T) {
	t.Parallel()

	t.Run("strict with prerequisite errors skips without touching db", func(t *testing.T) {
		t.Parallel()
		var events []registry.Event
		err := runGlobalComplianceEvaluations(context.Background(), nil, nil, globalEvalModeStrict, true, func(e registry.Event) {
			events = append(events, e)
		})
		if err != nil {
			t.Fatalf("runGlobalComplianceEvaluations(strict, prereqErr=true) error = %v, want nil", err)
		}
		if len(events) != 1 || events[0].Source != "rules" || events[0].Stage != "global" {
			t.Fatalf("reported events = %+v, want 1 rules/global skip event", events)
		}
	})

	for _, tc := range []struct {
		name      string
		mode      string
		prereqErr bool
	}{
		{name: "best-effort with prerequisite errors runs engine", mode: globalEvalModeBestEffort, prereqErr: true},
		{name: "strict without prerequisite errors runs engine", mode: globalEvalModeStrict, prereqErr: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var events []registry.Event
			err := runGlobalComplianceEvaluations(context.Background(), nil, nil, tc.mode, tc.prereqErr, func(e registry.Event) {
				events = append(events, e)
			})
			if err == nil || !strings.Contains(err.Error(), "missing db queries") {
				t.Fatalf("runGlobalComplianceEvaluations(%s, prereqErr=%v) error = %v, want missing db queries", tc.mode, tc.prereqErr, err)
			}
			if len(events) != 0 {
				t.Fatalf("reported events = %+v, want none when engine runs", events)
			}
		})
	}
}

type capturingMetricsProvider struct {
	gotKinds []string
	gotNames []string
}

func (p *capturingMetricsProvider) FetchMetrics(_ context.Context, _ *gen.Queries, _ string, configuredKinds, configuredNames []string) (registry.ConnectorMetrics, error) {
	p.gotKinds = append([]string(nil), configuredKinds...)
	p.gotNames = append([]string(nil), configuredNames...)
	return registry.ConnectorMetrics{Total: 1, Anchored: 1}, nil
}

type orchestratorMetricsTestDef struct {
	kind       string
	sourceName string
	provider   registry.MetricsProvider
}

func (d orchestratorMetricsTestDef) Kind() string                              { return d.kind }
func (d orchestratorMetricsTestDef) DisplayName() string                       { return d.kind }
func (d orchestratorMetricsTestDef) Role() registry.IntegrationRole            { return registry.RoleApp }
func (d orchestratorMetricsTestDef) DecodeConfig([]byte) (any, error)          { return d.sourceName, nil }
func (d orchestratorMetricsTestDef) ValidateConfig(any) error                  { return nil }
func (d orchestratorMetricsTestDef) IsConfigured(any) bool                     { return d.sourceName != "" }
func (d orchestratorMetricsTestDef) SourceName(any) string                     { return d.sourceName }
func (d orchestratorMetricsTestDef) MetricsProvider() registry.MetricsProvider { return d.provider }
func (d orchestratorMetricsTestDef) NewIntegration(any) (registry.Integration, error) {
	return nil, nil
}

func TestOrchestrator_MetricsFetchUsesAllConfiguredSourcesFromRegistry(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "orch_metrics_cfg"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		// Configure both Okta (enabled) and GitHub (enabled) in connector_configs, plus Datadog (disabled).
		for _, row := range []struct {
			kind    string
			enabled bool
		}{
			{configstore.KindOkta, true},
			{configstore.KindGitHub, true},
			{configstore.KindDatadog, false},
		} {
			if _, err := pool.Exec(ctx, `
				INSERT INTO connector_configs (kind, enabled, config, updated_at)
				VALUES ($1, $2, '{}'::jsonb, now())
				ON CONFLICT (kind) DO UPDATE SET enabled = EXCLUDED.enabled, config = EXCLUDED.config
			`, row.kind, row.enabled); err != nil {
				t.Fatalf("seed connector_configs(%s): %v", row.kind, err)
			}
		}

		ghProvider := &capturingMetricsProvider{}
		reg := registry.NewRegistry()
		_ = reg.Register(orchestratorMetricsTestDef{kind: configstore.KindOkta, sourceName: "acme.okta.com"})
		_ = reg.Register(orchestratorMetricsTestDef{kind: configstore.KindGitHub, sourceName: "acme", provider: ghProvider})
		_ = reg.Register(orchestratorMetricsTestDef{kind: configstore.KindDatadog, sourceName: "datadoghq.com"})

		orch := NewOrchestrator(pool, reg)
		orch.SetLockManager(orchestratorTestLockManager{})
		orch.SetRunMode(registry.RunModeFull)
		orch.identityFn = func(context.Context, *gen.Queries, []string, []string) (identity.Stats, error) {
			return identity.Stats{}, nil
		}
		orch.globalEvalFn = func(context.Context, *gen.Queries, *pgxpool.Pool, string, bool, func(registry.Event)) error {
			return nil
		}

		// Run ONLY GitHub in this sync execution; metrics fetch must still see Okta as configured.
		if err := orch.AddIntegration(&orchestratorCountingIntegration{
			kind: configstore.KindGitHub,
			name: "acme",
			role: registry.RoleApp,
		}); err != nil {
			t.Fatalf("AddIntegration(): %v", err)
		}
		if err := orch.RunOnce(ctx); err != nil {
			t.Fatalf("RunOnce(): %v", err)
		}

		wantKinds := []string{"okta", "github"}
		wantNames := []string{"acme.okta.com", "acme"}
		if !slices.Equal(ghProvider.gotKinds, wantKinds) || !slices.Equal(ghProvider.gotNames, wantNames) {
			t.Fatalf("FetchMetrics configured sources = (%v, %v), want (%v, %v)", ghProvider.gotKinds, ghProvider.gotNames, wantKinds, wantNames)
		}
	})
}

type metricReadCounter struct {
	gen.DBTX
	lists, summaries int
}

func (db *metricReadCounter) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	db.lists++
	return db.DBTX.Query(ctx, sql, args...)
}

func (db *metricReadCounter) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	db.summaries++
	return db.DBTX.QueryRow(ctx, sql, args...)
}

func TestOrchestrator_OktaMetricSources(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "orch_okta_metrics"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		if _, err := pool.Exec(ctx, "UPDATE connector_configs SET enabled = true WHERE kind IN ('okta', 'github')"); err != nil {
			t.Fatal(err)
		}

		builtin := okta.NewDefinition(1).MetricsProvider()
		for _, tc := range []struct {
			name                     string
			provider                 registry.MetricsProvider
			mixed                    bool
			github                   registry.MetricsProvider
			wantLists, wantSummaries int
		}{
			{"built-in", builtin, false, nil, 0, 1},
			{"custom", &capturingMetricsProvider{}, false, nil, 1, 0},
			{"mixed", builtin, true, &capturingMetricsProvider{}, 1, 1},
			{"mixed without peer metrics", builtin, true, nil, 1, 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				reg := registry.NewRegistry()
				if err := reg.Register(orchestratorMetricsTestDef{kind: "okta", sourceName: "metrics.okta.com", provider: tc.provider}); err != nil {
					t.Fatal(err)
				}
				if err := reg.Register(orchestratorMetricsTestDef{kind: "github", sourceName: "acme", provider: tc.github}); err != nil {
					t.Fatal(err)
				}
				orch := NewOrchestrator(pool, reg)
				orch.SetLockManager(orchestratorTestLockManager{})
				orch.SetRunMode(registry.RunModeTail)
				db := &metricReadCounter{DBTX: pool}
				orch.q = gen.New(db)
				if err := orch.AddIntegration(&orchestratorCountingIntegration{name: "metrics.okta.com"}); err != nil {
					t.Fatal(err)
				}
				if tc.mixed {
					if err := orch.AddIntegration(&orchestratorCountingIntegration{kind: "github", name: "run-only", role: registry.RoleApp}); err != nil {
						t.Fatal(err)
					}
				}
				if err := orch.RunOnce(ctx); err != nil {
					t.Fatal(err)
				}
				if db.lists != tc.wantLists || db.summaries != tc.wantSummaries {
					t.Errorf("metric reads = (%d, %d), want (%d, %d)", db.lists, db.summaries, tc.wantLists, tc.wantSummaries)
				}
				for _, provider := range []registry.MetricsProvider{tc.provider, tc.github} {
					if p, ok := provider.(*capturingMetricsProvider); ok {
						if !slices.Equal(p.gotKinds, []string{"okta", "github"}) || !slices.Equal(p.gotNames, []string{"metrics.okta.com", "acme"}) {
							t.Errorf("unexpected configured sources: (%v, %v)", p.gotKinds, p.gotNames)
						}
					}
				}
			})
		}
	})
}
