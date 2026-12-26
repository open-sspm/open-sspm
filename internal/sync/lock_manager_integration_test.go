package sync

import (
	"context"
	"testing"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

func TestAdvisoryLockReleaseClosesConnectionOnUnlockError(t *testing.T) {
	t.Parallel()

	testdb.WithDatabase(t, testdb.Options{NamePrefix: "opensspm_advisory_lock"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)

		mgr, err := NewLockManager(pool, LockManagerConfig{Mode: LockModeAdvisory})
		if err != nil {
			t.Fatalf("NewLockManager(): %v", err)
		}

		lock, acquired, err := mgr.TryAcquire(ctx, "okta", "acme.okta.com")
		if err != nil || !acquired {
			t.Fatalf("TryAcquire(1) = (%v, %v), want (true, nil)", acquired, err)
		}

		// Force ReleaseAdvisoryLock to fail by passing an already-canceled context.
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		if err := lock.Release(canceledCtx); err == nil {
			t.Fatal("Release(canceledCtx) = nil, want error")
		}

		// Because the failed unlock closed the underlying session connection
		// instead of returning it to pgxpool, the session-scoped advisory lock
		// must be released and immediately re-acquirable.
		lock2, acquired2, err := mgr.TryAcquire(ctx, "okta", "acme.okta.com")
		if err != nil || !acquired2 {
			t.Fatalf("TryAcquire(2) = (%v, %v), want (true, nil) after failed unlock closed connection", acquired2, err)
		}
		if err := lock2.Release(ctx); err != nil {
			t.Fatalf("Release(lock2): %v", err)
		}
	})
}
