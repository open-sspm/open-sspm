package sync

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

func TestSyncJobStore_ManualPromotesPendingScheduledJob(t *testing.T) {
	t.Parallel()

	withSyncJobsTestDB(t, func(ctx context.Context, store *dbSyncJobStore) {
		if err := store.EnqueueScheduledSyncJob(ctx, syncJobLaneFull, "", ""); err != nil {
			t.Fatalf("EnqueueScheduledSyncJob() err = %v", err)
		}
		if err := store.EnqueueManualSyncJob(ctx, syncJobLaneFull, "", ""); err != nil {
			t.Fatalf("EnqueueManualSyncJob() err = %v", err)
		}

		job, ok, err := store.getActiveSyncJobByScope(ctx, syncJobLaneFull, "", "")
		if err != nil {
			t.Fatalf("getActiveSyncJobByScope() err = %v", err)
		}
		if !ok {
			t.Fatalf("expected active sync job")
		}
		if job.TriggerKind != syncJobTriggerKindManual || job.Status != syncJobStatusPending || job.RerunRequested {
			t.Fatalf("active job = %+v", job)
		}
	})
}

func TestSyncJobStore_ClaimSkipsDelayedScheduledJobs(t *testing.T) {
	t.Parallel()

	withSyncJobsTestDB(t, func(ctx context.Context, store *dbSyncJobStore) {
		if err := store.createSyncJob(ctx, syncJobLaneFull, "", "", syncJobTriggerKindScheduled, time.Now().Add(time.Hour), 0, false); err != nil {
			t.Fatalf("createSyncJob(delayed scheduled) err = %v", err)
		}
		if err := store.createSyncJob(ctx, syncJobLaneFull, "github", "Acme", syncJobTriggerKindManual, time.Now(), 0, false); err != nil {
			t.Fatalf("createSyncJob(manual) err = %v", err)
		}

		job, ok, err := store.ClaimNextSyncJobByLane(ctx, syncJobLaneFull, "claimant", 60)
		if err != nil {
			t.Fatalf("ClaimNextSyncJobByLane() err = %v", err)
		}
		if !ok {
			t.Fatalf("expected claimable sync job")
		}
		if job.TriggerKind != syncJobTriggerKindManual || job.ConnectorKind != "github" || job.SourceName != "Acme" {
			t.Fatalf("claimed job = %+v", job)
		}
	})
}

func TestSyncJobStore_RunningScheduledJobCanRerunAsManual(t *testing.T) {
	t.Parallel()

	withSyncJobsTestDB(t, func(ctx context.Context, store *dbSyncJobStore) {
		if err := store.EnqueueScheduledSyncJob(ctx, syncJobLaneFull, "", ""); err != nil {
			t.Fatalf("EnqueueScheduledSyncJob() err = %v", err)
		}

		job, ok, err := store.ClaimNextSyncJobByLane(ctx, syncJobLaneFull, "claimant", 60)
		if err != nil {
			t.Fatalf("ClaimNextSyncJobByLane() err = %v", err)
		}
		if !ok {
			t.Fatalf("expected claimable sync job")
		}

		runningJob, marked, err := store.MarkSyncJobRunning(ctx, job.ID, "claimant")
		if err != nil {
			t.Fatalf("MarkSyncJobRunning() err = %v", err)
		}
		if !marked || runningJob.TriggerKind != syncJobTriggerKindScheduled {
			t.Fatalf("running job = %+v, marked=%v", runningJob, marked)
		}

		if err := store.EnqueueManualSyncJob(ctx, syncJobLaneFull, "", ""); err != nil {
			t.Fatalf("EnqueueManualSyncJob() err = %v", err)
		}
		if marked, err := store.CompleteScheduledSyncJobSuccess(ctx, job.ID, "claimant"); err != nil {
			t.Fatalf("CompleteScheduledSyncJobSuccess() err = %v", err)
		} else if !marked {
			t.Fatalf("expected scheduled completion to update row")
		}

		active, ok, err := store.getActiveSyncJobByScope(ctx, syncJobLaneFull, "", "")
		if err != nil {
			t.Fatalf("getActiveSyncJobByScope() err = %v", err)
		}
		if !ok {
			t.Fatalf("expected pending rerun job")
		}
		if active.TriggerKind != syncJobTriggerKindManual || active.Status != syncJobStatusPending || active.RerunRequested || active.AttemptCount != 0 {
			t.Fatalf("active rerun job = %+v", active)
		}
	})
}

func TestSyncJobStore_DuplicatePendingManualJobReturnsQueuedError(t *testing.T) {
	t.Parallel()

	withSyncJobsTestDB(t, func(ctx context.Context, store *dbSyncJobStore) {
		if err := store.EnqueueManualSyncJob(ctx, syncJobLaneFull, "", ""); err != nil {
			t.Fatalf("EnqueueManualSyncJob() err = %v", err)
		}
		if err := store.EnqueueManualSyncJob(ctx, syncJobLaneFull, "", ""); !errors.Is(err, errPendingSyncJobExists) {
			t.Fatalf("EnqueueManualSyncJob() err = %v, want errPendingSyncJobExists", err)
		}
	})
}

func TestSyncJobStore_ScheduledSkipsActiveScopes(t *testing.T) {
	t.Parallel()

	withSyncJobsTestDB(t, func(ctx context.Context, store *dbSyncJobStore) {
		if _, err := store.db.Exec(ctx, `
			INSERT INTO sync_jobs (id, lane, connector_kind, source_name, trigger_kind, status, resource, available_at)
			VALUES
			  (gen_random_uuid(), 'full', 'github', 'Delayed', 'scheduled', 'pending', NULL, now() + interval '1 hour'),
			  (gen_random_uuid(), 'full', 'github', 'Manual', 'manual', 'claimed', NULL, now()),
			  (gen_random_uuid(), 'full', 'github', 'Scoped', 'scheduled', 'running', 'users', now())
		`); err != nil {
			t.Fatal(err)
		}
		for _, source := range []string{"Delayed", "Manual", "Scoped", "Other"} {
			if err := store.EnqueueScheduledSyncJob(ctx, " FULL ", " GitHub ", source); err != nil {
				t.Fatalf("enqueue %s: %v", source, err)
			}
		}
		var total, fresh int
		if err := store.db.QueryRow(ctx, `
			SELECT count(*), count(*) FILTER (WHERE source_name = 'Other' AND status = 'pending')
			FROM sync_jobs
		`).Scan(&total, &fresh); err != nil {
			t.Fatal(err)
		}
		if total != 4 || fresh != 1 {
			t.Fatalf("total jobs = %d, fresh jobs = %d, want 4 and 1", total, fresh)
		}
	})
}

func TestScheduledSyncJobRunnerEnqueuesOneActiveJob(t *testing.T) {
	t.Parallel()

	testdb.WithDatabase(t, testdb.Options{NamePrefix: "opensspm_syncjobs"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		listener, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Release()
		if _, err := listener.Exec(ctx, "LISTEN "+syncJobNotifyChannelFull); err != nil {
			t.Fatal(err)
		}

		runner := NewScheduledSyncJobRunner(NewSyncJobStore(pool), registry.RunModeFull)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				<-start
				if err := runner.RunOnce(ctx); err != nil {
					t.Errorf("concurrent RunOnce: %v", err)
				}
			})
		}
		close(start)
		wg.Wait()
		if err := runner.RunOnce(ctx); err != nil {
			t.Fatalf("duplicate RunOnce: %v", err)
		}

		// Mark the end of the notification stream without relying on a timeout.
		if _, err := pool.Exec(ctx, "SELECT pg_notify($1, 'done')", syncJobNotifyChannelFull); err != nil {
			t.Fatal(err)
		}
		for _, want := range []string{"", "done"} {
			n, err := listener.Conn().WaitForNotification(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if n.Payload != want {
				t.Fatalf("notification payload = %q, want %q", n.Payload, want)
			}
		}

		var count int
		if err := pool.QueryRow(ctx, `
			SELECT count(*)
			FROM sync_jobs
			WHERE lane = 'full'
			  AND trigger_kind = 'scheduled'
			  AND status IN ('pending', 'claimed', 'running')
		`).Scan(&count); err != nil {
			t.Fatalf("count active scheduled jobs: %v", err)
		}
		if count != 1 {
			t.Fatalf("active scheduled jobs = %d, want 1", count)
		}
	})
}

func TestSyncJobStore_DuplicateClaimedManualJobReturnsBusyError(t *testing.T) {
	t.Parallel()

	withSyncJobsTestDB(t, func(ctx context.Context, store *dbSyncJobStore) {
		if err := store.EnqueueManualSyncJob(ctx, syncJobLaneFull, "", ""); err != nil {
			t.Fatalf("EnqueueManualSyncJob() err = %v", err)
		}

		job, ok, err := store.ClaimNextSyncJobByLane(ctx, syncJobLaneFull, "claimant", 60)
		if err != nil {
			t.Fatalf("ClaimNextSyncJobByLane() err = %v", err)
		}
		if !ok {
			t.Fatalf("expected claimable sync job")
		}
		if !job.ID.Valid {
			t.Fatalf("claimed job = %+v", job)
		}

		if err := store.EnqueueManualSyncJob(ctx, syncJobLaneFull, "", ""); !errors.Is(err, errActiveSyncJobExists) {
			t.Fatalf("EnqueueManualSyncJob() err = %v, want errActiveSyncJobExists", err)
		}
	})
}

func withSyncJobsTestDB(t *testing.T, fn func(context.Context, *dbSyncJobStore)) {
	t.Helper()

	testdb.WithDatabase(t, testdb.Options{NamePrefix: "opensspm_syncjobs"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		store, ok := NewSyncJobStore(pool).(*dbSyncJobStore)
		if !ok || store == nil {
			t.Fatalf("NewSyncJobStore() did not return *dbSyncJobStore")
		}

		fn(ctx, store)
	})
}
