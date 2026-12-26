package registry

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/readmodels"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

const syncRunsTestConnectorSecretKey = "0123456789abcdef0123456789abcdef"

func TestReclaimRunningSyncRunsBySourcePreservesLatestFinishedRun(t *testing.T) {
	t.Parallel()

	withSyncRunsTestDB(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		startedAt := time.Now().Add(-96 * time.Hour).UTC().Truncate(time.Microsecond)
		oldRunID := insertSyncRunRow(t, ctx, pool, syncRunSeed{
			SourceKind: "okta",
			SourceName: "acme",
			Status:     "running",
			StartedAt:  startedAt,
		})
		successFinishedAt := time.Now().Add(-time.Hour).UTC().Truncate(time.Microsecond)
		insertSyncRunRow(t, ctx, pool, syncRunSeed{
			SourceKind: "okta",
			SourceName: "acme",
			Status:     "success",
			StartedAt:  successFinishedAt.Add(-5 * time.Minute),
			FinishedAt: &successFinishedAt,
		})

		rows, err := q.ReclaimRunningSyncRunsBySource(ctx, gen.ReclaimRunningSyncRunsBySourceParams{
			SourceKinds: []string{"okta"},
			SourceName:  "acme",
			Message:     syncRunReclaimedMessage,
			ErrorKind:   SyncErrorKindStaleReclaimed,
		})
		if err != nil {
			t.Fatalf("ReclaimRunningSyncRunsBySource() err = %v", err)
		}
		if rows != 1 {
			t.Fatalf("ReclaimRunningSyncRunsBySource() rows = %d, want 1", rows)
		}

		state := fetchSyncRunState(t, ctx, pool, oldRunID)
		if state.Status != SyncStatusCanceled {
			t.Fatalf("reclaimed status = %q, want %q", state.Status, SyncStatusCanceled)
		}
		if state.ErrorKind != SyncErrorKindStaleReclaimed {
			t.Fatalf("reclaimed error_kind = %q, want %q", state.ErrorKind, SyncErrorKindStaleReclaimed)
		}
		if state.Message != syncRunReclaimedMessage {
			t.Fatalf("reclaimed message = %q, want %q", state.Message, syncRunReclaimedMessage)
		}
		if !state.FinishedAt.Valid {
			t.Fatalf("reclaimed finished_at is invalid")
		}
		if !state.FinishedAt.Time.Equal(state.StartedAt) {
			t.Fatalf("reclaimed finished_at = %v, want started_at %v", state.FinishedAt.Time, state.StartedAt)
		}

		rollups, err := q.GetSyncRunRollupsForSources(ctx, gen.GetSyncRunRollupsForSourcesParams{
			SourceKinds: []string{"okta"},
			SourceNames: []string{"acme"},
			RunModes:    []string{string(RunModeFull)},
		})
		if err != nil {
			t.Fatalf("GetSyncRunRollupsForSources() err = %v", err)
		}
		if len(rollups) != 1 {
			t.Fatalf("GetSyncRunRollupsForSources() rows = %d, want 1", len(rollups))
		}
		row := rollups[0]
		if row.RunningCount != 0 {
			t.Fatalf("running_count = %d, want 0", row.RunningCount)
		}
		if !row.LastRunStatus.Valid || row.LastRunStatus.String != "success" {
			t.Fatalf("last_run_status = %+v, want success", row.LastRunStatus)
		}
	})
}

func TestSyncRunTransitionsNoOpAfterReclaim(t *testing.T) {
	t.Parallel()

	withSyncRunsTestDB(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		startedAt := time.Now().Add(-24 * time.Hour).UTC().Truncate(time.Microsecond)
		runID := insertSyncRunRow(t, ctx, pool, syncRunSeed{
			SourceKind: "github",
			SourceName: "acme",
			Status:     "running",
			StartedAt:  startedAt,
		})

		if _, err := q.ReclaimRunningSyncRunsBySource(ctx, gen.ReclaimRunningSyncRunsBySourceParams{
			SourceKinds: []string{"github"},
			SourceName:  "acme",
			Message:     syncRunReclaimedMessage,
			ErrorKind:   SyncErrorKindStaleReclaimed,
		}); err != nil {
			t.Fatalf("ReclaimRunningSyncRunsBySource() err = %v", err)
		}

		if err := q.MarkSyncRunSuccess(ctx, gen.MarkSyncRunSuccessParams{
			ID:    runID,
			Stats: []byte(`{"counts":{}}`),
		}); err != nil {
			t.Fatalf("MarkSyncRunSuccess() err = %v", err)
		}
		if err := q.FailSyncRun(ctx, gen.FailSyncRunParams{
			ID:        runID,
			Status:    SyncStatusError,
			Message:   "late failure",
			ErrorKind: SyncErrorKindDB,
		}); err != nil {
			t.Fatalf("FailSyncRun() err = %v", err)
		}

		state := fetchSyncRunState(t, ctx, pool, runID)
		if state.Status != SyncStatusCanceled {
			t.Fatalf("status after late transitions = %q, want %q", state.Status, SyncStatusCanceled)
		}
		if state.ErrorKind != SyncErrorKindStaleReclaimed {
			t.Fatalf("error_kind after late transitions = %q, want %q", state.ErrorKind, SyncErrorKindStaleReclaimed)
		}
		if state.Message != syncRunReclaimedMessage {
			t.Fatalf("message after late transitions = %q, want %q", state.Message, syncRunReclaimedMessage)
		}
		if !state.FinishedAt.Valid || !state.FinishedAt.Time.Equal(state.StartedAt) {
			t.Fatalf("finished_at after late transitions = %+v, want started_at %v", state.FinishedAt, state.StartedAt)
		}
	})
}

func TestStartSyncRunReclaimsCrossLaneRunningRows(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		sourceKind   string
		sourceName   string
		existingMode RunMode
		startMode    RunMode
	}{
		{"same-lane full reclaims full", "google_workspace", "C0123", RunModeFull, RunModeFull},
		{"starting full reclaims discovery", "okta", "acme", RunModeDiscovery, RunModeFull},
		{"starting discovery reclaims full", "okta", "acme", RunModeFull, RunModeDiscovery},
		{"starting tail reclaims full", "okta", "acme", RunModeFull, RunModeTail},
		{"starting full reclaims tail", "okta", "acme", RunModeTail, RunModeFull},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			withSyncRunsTestDB(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
				oldRunID := insertSyncRunRow(t, ctx, pool, syncRunSeed{
					SourceKind: tt.sourceKind,
					SourceName: tt.sourceName,
					RunMode:    tt.existingMode,
					Status:     "running",
					StartedAt:  time.Now().Add(-2 * time.Hour).UTC().Truncate(time.Microsecond),
				})

				newRunID, err := StartSyncRunWithMode(ctx, q, tt.sourceKind, tt.sourceName, tt.startMode)
				if err != nil {
					t.Fatalf("StartSyncRunWithMode() err = %v", err)
				}
				if newRunID == 0 {
					t.Fatalf("StartSyncRunWithMode() returned zero id")
				}

				oldState := fetchSyncRunState(t, ctx, pool, oldRunID)
				if oldState.Status != SyncStatusCanceled || oldState.ErrorKind != SyncErrorKindStaleReclaimed {
					t.Fatalf("old run state = %+v, want canceled/stale_reclaimed", oldState)
				}

				newState := fetchSyncRunState(t, ctx, pool, newRunID)
				if newState.Status != "running" || newState.FinishedAt.Valid {
					t.Fatalf("new run state = %+v, want running with NULL finished_at", newState)
				}

				var runningCount int
				var runningID int64
				if err := pool.QueryRow(ctx, `
					SELECT count(*), COALESCE(max(id), 0)
					FROM sync_runs
					WHERE source_kind = $1 AND source_name = $2 AND status = 'running'
				`, strings.ToLower(strings.TrimSpace(tt.sourceKind)), tt.sourceName).Scan(&runningCount, &runningID); err != nil {
					t.Fatalf("count running sync_runs: %v", err)
				}
				if runningCount != 1 || runningID != newRunID {
					t.Fatalf("running sync_runs = (%d, max_id=%d), want (1, %d)", runningCount, runningID, newRunID)
				}
			})
		})
	}
}

func TestFinalizeAppRunRollsBackSuccessWhenReadModelRefreshFails(t *testing.T) {
	t.Parallel()

	withSyncRunsTestDB(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		runID, err := StartSyncRun(ctx, q, "github", "acme")
		if err != nil {
			t.Fatalf("StartSyncRun() err = %v", err)
		}

		if _, err := pool.Exec(ctx, `
			UPDATE connector_configs
			SET config = '"broken"'::jsonb
			WHERE kind = 'okta'
		`); err != nil {
			t.Fatalf("update connector_configs: %v", err)
		}

		finalizeCtx := readmodels.WithRefreshConfig(ctx, readmodels.RefreshConfig{})
		err = FinalizeAppRun(finalizeCtx, q, pool, runID, "github", "acme", 2*time.Second)
		if err == nil {
			t.Fatalf("FinalizeAppRun() error = nil, want non-nil")
		}

		state := fetchSyncRunState(t, ctx, pool, runID)
		if state.Status != "running" {
			t.Fatalf("status after failed finalize = %q, want running", state.Status)
		}

		failedErr := FailSyncRun(ctx, q, runID, err, SyncErrorKindDB)
		if failedErr == nil {
			t.Fatalf("FailSyncRun() error = nil, want original error")
		}

		state = fetchSyncRunState(t, ctx, pool, runID)
		if state.Status != SyncStatusError {
			t.Fatalf("status after FailSyncRun = %q, want %q", state.Status, SyncStatusError)
		}
	})
}

func TestFinalizeAppRunRefreshesNonHumanFreshnessFromCurrentSuccess(t *testing.T) {
	t.Parallel()

	withSyncRunsTestDB(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		upsertSyncRunsTestConnectorConfig(t, ctx, pool, configstore.KindGitHub, true, configstore.GitHubConfig{Org: "acme"})

		runID, err := StartSyncRun(ctx, q, configstore.KindGitHub, "acme")
		if err != nil {
			t.Fatalf("StartSyncRun() err = %v", err)
		}

		appAssetID := insertSyncRunsTestAppAsset(t, ctx, pool, q, runID, configstore.KindGitHub, "acme", "github_app", "github-actions", "GitHub Actions")

		finalizeCtx := readmodels.WithRefreshConfig(ctx, readmodels.RefreshConfig{SyncGitHubInterval: time.Hour})
		if err := FinalizeAppRun(finalizeCtx, q, pool, runID, configstore.KindGitHub, "acme", 2*time.Second); err != nil {
			t.Fatalf("FinalizeAppRun() err = %v", err)
		}

		var (
			freshnessState   string
			hasStaleEvidence bool
		)
		if err := pool.QueryRow(ctx, `
			SELECT freshness_state, has_stale_evidence
			FROM non_human_principals
			WHERE principal_ref = $1
		`, "app-asset-"+strconv.FormatInt(appAssetID, 10)).Scan(&freshnessState, &hasStaleEvidence); err != nil {
			t.Fatalf("select non_human_principals freshness: %v", err)
		}
		if freshnessState != "current" {
			t.Fatalf("freshness_state = %q, want current", freshnessState)
		}
		if hasStaleEvidence {
			t.Fatalf("has_stale_evidence = true, want false")
		}
	})
}

func TestFinalizeDiscoveryRunWithHooksRollsBackOnHookError(t *testing.T) {
	t.Parallel()

	withSyncRunsTestDB(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		runID, err := StartSyncRunWithMode(ctx, q, "okta", "acme", RunModeDiscovery)
		if err != nil {
			t.Fatalf("StartSyncRunWithMode() err = %v", err)
		}
		appID := seedSyncRunsTestDiscoveryRow(t, ctx, pool, runID, "domain:slack.com", "okta", "acme", "okta-slack-1", "evt-1")

		hookErr := errors.New("auto-binding boom")
		err = FinalizeDiscoveryRunWithHooks(ctx, q, pool, runID, "okta", "acme", time.Second, nil, func(context.Context, *gen.Queries) error {
			return hookErr
		})
		if !errors.Is(err, hookErr) {
			t.Fatalf("FinalizeDiscoveryRunWithHooks() err = %v, want %v", err, hookErr)
		}

		state := fetchSyncRunState(t, ctx, pool, runID)
		if state.Status != "running" {
			t.Fatalf("sync run status = %q, want running after rollback", state.Status)
		}

		var promotedSources, promotedEvents int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM saas_app_sources WHERE saas_app_id = $1 AND last_observed_run_id IS NOT NULL`, appID).Scan(&promotedSources); err != nil {
			t.Fatalf("count promoted sources: %v", err)
		}
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM saas_app_events WHERE saas_app_id = $1 AND last_observed_run_id IS NOT NULL`, appID).Scan(&promotedEvents); err != nil {
			t.Fatalf("count promoted events: %v", err)
		}
		if promotedSources != 0 || promotedEvents != 0 {
			t.Fatalf("promoted rows after hook error = (%d sources, %d events), want (0, 0)", promotedSources, promotedEvents)
		}
	})
}

func TestFinalizeDiscoveryRunWithHooksPromotesBeforeHookAndCommitsBindings(t *testing.T) {
	t.Parallel()

	withSyncRunsTestDB(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		runID, err := StartSyncRunWithMode(ctx, q, "entra", "tenant-a", RunModeDiscovery)
		if err != nil {
			t.Fatalf("StartSyncRunWithMode() err = %v", err)
		}
		appID := seedSyncRunsTestDiscoveryRow(t, ctx, pool, runID, "domain:slack.com", "entra", "tenant-a", "sp-slack-1", "evt-entra-1")

		hookSawPromotedSource := false
		err = FinalizeDiscoveryRunWithHooks(ctx, q, pool, runID, "entra", "tenant-a", time.Second, nil, func(hookCtx context.Context, qtx *gen.Queries) error {
			sources, err := qtx.ListSaaSAppSourcesBySaaSAppID(hookCtx, appID)
			if err != nil {
				return err
			}
			hookSawPromotedSource = len(sources) == 1 && sources[0].SourceAppID == "sp-slack-1"
			return UpsertAndRecomputeSaaSAppBindings(hookCtx, qtx, []gen.UpsertSaaSAppBindingParams{{
				SaasAppID:           appID,
				ConnectorKind:       "entra",
				ConnectorSourceName: "tenant-a",
				BindingSource:       "auto",
				Confidence:          0.8,
				IsPrimary:           false,
			}})
		})
		if err != nil {
			t.Fatalf("FinalizeDiscoveryRunWithHooks() err = %v", err)
		}
		if !hookSawPromotedSource {
			t.Fatalf("onPromoted hook did not observe promoted first-run source")
		}

		state := fetchSyncRunState(t, ctx, pool, runID)
		if state.Status != "success" {
			t.Fatalf("sync run status = %q, want success", state.Status)
		}

		var bindingCount, primaryCount int
		if err := pool.QueryRow(ctx, `
			SELECT count(*), count(*) FILTER (WHERE is_primary)
			FROM saas_app_bindings
			WHERE saas_app_id = $1
		`, appID).Scan(&bindingCount, &primaryCount); err != nil {
			t.Fatalf("count bindings: %v", err)
		}
		if bindingCount != 1 || primaryCount != 1 {
			t.Fatalf("bindings = (%d total, %d primary), want (1, 1)", bindingCount, primaryCount)
		}
	})
}

func TestUpsertAndRecomputeSaaSAppBindings(t *testing.T) {
	t.Parallel()

	withSyncRunsTestDB(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		var appID, creator int64
		if err := tx.QueryRow(ctx, "INSERT INTO saas_apps (canonical_key) VALUES ('domain:example.org') RETURNING id").Scan(&appID); err != nil {
			t.Fatal(err)
		}
		if err := tx.QueryRow(ctx, "INSERT INTO auth_users (email, password_hash) VALUES ('test@example.org', 'unused') RETURNING id").Scan(&creator); err != nil {
			t.Fatal(err)
		}
		apply := func(bindings ...gen.UpsertSaaSAppBindingParams) {
			t.Helper()
			if err := UpsertAndRecomputeSaaSAppBindings(ctx, q.WithTx(tx), bindings); err != nil {
				t.Fatal(err)
			}
		}
		check := func(want gen.UpsertSaaSAppBindingParams, primary bool) {
			t.Helper()
			want.IsPrimary = primary
			got := gen.UpsertSaaSAppBindingParams{SaasAppID: appID, ConnectorKind: want.ConnectorKind, ConnectorSourceName: want.ConnectorSourceName}
			if err := tx.QueryRow(ctx, `
				SELECT binding_source, confidence, is_primary, created_by_auth_user_id
				FROM saas_app_bindings
				WHERE saas_app_id = $1 AND connector_kind = $2 AND connector_source_name = $3
			`, appID, got.ConnectorKind, got.ConnectorSourceName).Scan(&got.BindingSource, &got.Confidence, &got.IsPrimary, &got.CreatedByAuthUserID); err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Fatalf("binding = %+v, want %+v", got, want)
			}
		}

		a := gen.UpsertSaaSAppBindingParams{SaasAppID: appID, ConnectorKind: "okta", ConnectorSourceName: "a", BindingSource: "auto", Confidence: 0.8}
		b := a
		b.ConnectorSourceName = "b"
		apply(b, a) // Equal confidence elects the lowest ID, assigned in sorted order.
		check(a, true)
		check(b, false)

		last := a
		last.Confidence = 0.1
		apply(a, b, last) // Duplicate keys retain stable last-write semantics.
		check(last, false)
		check(b, true)

		manual, attributed := a, b
		manual.BindingSource, manual.Confidence = "manual", 0.2
		manual.CreatedByAuthUserID, attributed.CreatedByAuthUserID = PgInt8(creator), PgInt8(creator)
		apply(manual, attributed)
		b.Confidence = 0.95
		apply(b, a)
		check(manual, true)
		attributed.Confidence = b.Confidence
		check(attributed, false)
	})
}

func TestFinalizeDiscoveryRunWithHooksConcurrentBindingElectionCommitsBothRuns(t *testing.T) {
	t.Parallel()

	withSyncRunsTestDB(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries) {
		entraRunID, err := StartSyncRunWithMode(ctx, q, "entra", "tenant-a", RunModeDiscovery)
		if err != nil {
			t.Fatalf("StartSyncRunWithMode(entra) err = %v", err)
		}
		googleRunID, err := StartSyncRunWithMode(ctx, q, configstore.KindGoogleWorkspace, "cust-a", RunModeDiscovery)
		if err != nil {
			t.Fatalf("StartSyncRunWithMode(google) err = %v", err)
		}

		appID := seedSyncRunsTestDiscoveryRow(t, ctx, pool, entraRunID, "domain:notion.so", "entra", "tenant-a", "entra-notion", "evt-entra-notion")
		appID2 := seedSyncRunsTestDiscoveryRow(t, ctx, pool, googleRunID, "domain:notion.so", configstore.KindGoogleWorkspace, "cust-a", "google-notion", "evt-google-notion")
		if appID != appID2 {
			t.Fatalf("expected shared saas_app_id, got %d vs %d", appID, appID2)
		}
		otherID := seedSyncRunsTestDiscoveryRow(t, ctx, pool, entraRunID, "domain:slack.com", "entra", "tenant-a", "entra-slack", "evt-entra-slack")
		seedSyncRunsTestDiscoveryRow(t, ctx, pool, googleRunID, "domain:slack.com", configstore.KindGoogleWorkspace, "cust-a", "google-slack", "evt-google-slack")

		bothAtHook := make(chan struct{})
		var arrived sync.WaitGroup
		arrived.Add(2)
		go func() {
			arrived.Wait()
			close(bothAtHook)
		}()

		type runSpec struct {
			runID      int64
			sourceKind string
			sourceName string
		}
		specs := []runSpec{
			{runID: entraRunID, sourceKind: "entra", sourceName: "tenant-a"},
			{runID: googleRunID, sourceKind: configstore.KindGoogleWorkspace, sourceName: "cust-a"},
		}
		errs := make([]error, len(specs))
		var wg sync.WaitGroup
		for idx, spec := range specs {
			wg.Add(1)
			go func(idx int, spec runSpec) {
				defer wg.Done()
				errs[idx] = FinalizeDiscoveryRunWithHooks(ctx, q, pool, spec.runID, spec.sourceKind, spec.sourceName, time.Second, nil, func(hookCtx context.Context, qtx *gen.Queries) error {
					arrived.Done()
					<-bothAtHook
					first := gen.UpsertSaaSAppBindingParams{
						SaasAppID:           appID,
						ConnectorKind:       spec.sourceKind,
						ConnectorSourceName: spec.sourceName,
						BindingSource:       "auto",
						Confidence:          0.8,
					}
					second := first
					second.SaasAppID = otherID
					if idx == 1 {
						first, second = second, first
					}
					return UpsertAndRecomputeSaaSAppBindings(hookCtx, qtx, []gen.UpsertSaaSAppBindingParams{first, second})
				})
			}(idx, spec)
		}
		wg.Wait()

		for idx, err := range errs {
			if err != nil {
				t.Fatalf("concurrent FinalizeDiscoveryRunWithHooks(%s) err = %v", specs[idx].sourceKind, err)
			}
		}

		for _, spec := range specs {
			if got := fetchSyncRunState(t, ctx, pool, spec.runID).Status; got != "success" {
				t.Fatalf("run %s status = %q, want success", spec.sourceKind, got)
			}
		}

		for _, id := range []int64{appID, otherID} {
			var bindingCount, primaryCount int
			if err := pool.QueryRow(ctx, `
				SELECT count(*), count(*) FILTER (WHERE is_primary)
				FROM saas_app_bindings
				WHERE saas_app_id = $1
			`, id).Scan(&bindingCount, &primaryCount); err != nil {
				t.Fatalf("count concurrent bindings: %v", err)
			}
			if bindingCount != 2 || primaryCount != 1 {
				t.Fatalf("app %d concurrent bindings = (%d total, %d primary), want (2, 1)", id, bindingCount, primaryCount)
			}
		}
	})
}

type syncRunSeed struct {
	SourceKind string
	SourceName string
	RunMode    RunMode
	Status     string
	StartedAt  time.Time
	FinishedAt *time.Time
	Message    string
	ErrorKind  string
}

type syncRunState struct {
	Status     string
	StartedAt  time.Time
	FinishedAt pgtype.Timestamptz
	Message    string
	ErrorKind  string
}

func withSyncRunsTestDB(t *testing.T, fn func(context.Context, *pgxpool.Pool, *gen.Queries)) {
	t.Helper()

	testdb.WithDatabase(t, testdb.Options{NamePrefix: "opensspm_syncruns"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		fn(ctx, pool, gen.New(pool))
	})
}

func insertSyncRunRow(t *testing.T, ctx context.Context, pool *pgxpool.Pool, seed syncRunSeed) int64 {
	t.Helper()

	seed.SourceKind = strings.TrimSpace(seed.SourceKind)
	seed.SourceName = strings.TrimSpace(seed.SourceName)
	seed.RunMode = seed.RunMode.Normalize()
	seed.Status = strings.TrimSpace(seed.Status)
	seed.Message = strings.TrimSpace(seed.Message)
	seed.ErrorKind = strings.TrimSpace(seed.ErrorKind)

	var (
		id         int64
		finishedAt pgtype.Timestamptz
	)
	if seed.FinishedAt != nil {
		finishedAt = pgtype.Timestamptz{Time: seed.FinishedAt.UTC(), Valid: true}
	}

	err := pool.QueryRow(ctx, `
		INSERT INTO sync_runs (source_kind, source_name, run_mode, status, started_at, finished_at, message, stats, error_kind)
		VALUES ($1, $2, $3, $4, $5, $6, $7, '{}'::jsonb, $8)
		RETURNING id
	`, seed.SourceKind, seed.SourceName, string(seed.RunMode), seed.Status, seed.StartedAt.UTC(), finishedAt, seed.Message, seed.ErrorKind).Scan(&id)
	if err != nil {
		t.Fatalf("insert sync run %s/%s: %v", seed.SourceKind, seed.SourceName, err)
	}
	return id
}

func fetchSyncRunState(t *testing.T, ctx context.Context, pool *pgxpool.Pool, runID int64) syncRunState {
	t.Helper()

	var state syncRunState
	err := pool.QueryRow(ctx, `
		SELECT status, started_at, finished_at, message, error_kind
		FROM sync_runs
		WHERE id = $1
	`, runID).Scan(&state.Status, &state.StartedAt, &state.FinishedAt, &state.Message, &state.ErrorKind)
	if err != nil {
		t.Fatalf("fetch sync run %d: %v", runID, err)
	}
	return state
}

func upsertSyncRunsTestConnectorConfig(t *testing.T, ctx context.Context, pool *pgxpool.Pool, kind string, enabled bool, cfg any) {
	t.Helper()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin connector config tx %s: %v", kind, err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	qtx := gen.New(pool).WithTx(tx)
	if _, err := qtx.UpdateConnectorConfigEnabled(ctx, gen.UpdateConnectorConfigEnabledParams{
		Kind:    kind,
		Enabled: enabled,
	}); err != nil {
		t.Fatalf("UpdateConnectorConfigEnabled(%s): %v", kind, err)
	}

	store := configstore.NewStore(nil, qtx, []byte(syncRunsTestConnectorSecretKey))
	if err := store.SaveConnectorConfigTx(ctx, qtx, kind, cfg); err != nil {
		t.Fatalf("SaveConnectorConfigTx(%s): %v", kind, err)
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit connector config %s: %v", kind, err)
	}
}

func seedSyncRunsTestDiscoveryRow(t *testing.T, ctx context.Context, pool *pgxpool.Pool, runID int64, canonicalKey, sourceKind, sourceName, sourceAppID, eventExternalID string) int64 {
	t.Helper()

	var appID int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO saas_apps (canonical_key, display_name)
		VALUES ($1, $1)
		ON CONFLICT (canonical_key) DO UPDATE SET updated_at = now()
		RETURNING id
	`, canonicalKey).Scan(&appID); err != nil {
		t.Fatalf("upsert saas_app %s: %v", canonicalKey, err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO saas_app_sources (saas_app_id, source_kind, source_name, source_app_id, source_app_name, seen_in_run_id, seen_at)
		VALUES ($1, $2, $3, $4, $4, $5, now())
	`, appID, sourceKind, sourceName, sourceAppID, runID); err != nil {
		t.Fatalf("insert saas_app_sources: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO saas_app_events (saas_app_id, source_kind, source_name, signal_kind, event_external_id, source_app_id, observed_at, seen_in_run_id, seen_at)
		VALUES ($1, $2, $3, 'oauth_grant', $4, $5, now(), $6, now())
	`, appID, sourceKind, sourceName, eventExternalID, sourceAppID, runID); err != nil {
		t.Fatalf("insert saas_app_events: %v", err)
	}
	return appID
}

func insertSyncRunsTestAppAsset(t *testing.T, ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, runID int64, sourceKind, sourceName, assetKind, externalID, displayName string) int64 {
	t.Helper()

	now := pgtype.Timestamptz{Time: time.Now().UTC(), Valid: true}
	if _, err := q.UpsertAppAssetsBulkBySource(ctx, gen.UpsertAppAssetsBulkBySourceParams{
		SourceKind:        sourceKind,
		SourceName:        sourceName,
		SeenInRunID:       runID,
		AssetKinds:        []string{assetKind},
		ExternalIds:       []string{externalID},
		ParentExternalIds: []string{""},
		DisplayNames:      []string{displayName},
		Statuses:          []string{"active"},
		CreatedAtSources:  []pgtype.Timestamptz{now},
		UpdatedAtSources:  []pgtype.Timestamptz{now},
		RawJsons:          [][]byte{[]byte(`{}`)},
	}); err != nil {
		t.Fatalf("UpsertAppAssetsBulkBySource(%s/%s): %v", sourceKind, externalID, err)
	}

	var id int64
	if err := pool.QueryRow(ctx, `
		SELECT id
		FROM app_assets
		WHERE source_kind = $1
		  AND source_name = $2
		  AND asset_kind = $3
		  AND external_id = $4
		  AND seen_in_run_id = $5
	`, sourceKind, sourceName, assetKind, externalID, runID).Scan(&id); err != nil {
		t.Fatalf("select unpromoted app_asset (%s/%s): %v", sourceKind, externalID, err)
	}

	return id
}
