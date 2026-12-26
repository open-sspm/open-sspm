package sync

import (
	"context"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/db/gen"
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
		advLock, ok := lock.(*advisoryLock)
		if !ok {
			t.Fatalf("lock type = %T, want *advisoryLock", lock)
		}
		rawConn := advLock.conn.Conn()

		// Acquire an independent backend session BEFORE releasing lock so it cannot
		// reuse lock's pooled connection (Postgres advisory locks are re-entrant on
		// the same session, so testing on a distinct session is required).
		otherConn, err := pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("pool.Acquire(otherConn): %v", err)
		}
		defer otherConn.Release()
		otherQ := gen.New(otherConn)

		// While lock is held, the separate session cannot acquire the same key.
		otherAcquired, err := otherQ.TryAcquireAdvisoryLock(ctx, advLock.key)
		if err != nil || otherAcquired {
			t.Fatalf("TryAcquireAdvisoryLock(otherConn while held) = (%v, %v), want (false, nil)", otherAcquired, err)
		}

		// Force ReleaseAdvisoryLock to fail by passing an already-canceled context.
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		if err := lock.Release(canceledCtx); err == nil {
			t.Fatal("Release(canceledCtx) = nil, want error")
		}

		// Original connection must be closed rather than returned open to pgxpool.
		if !rawConn.IsClosed() {
			t.Fatal("expected underlying pgx.Conn to be closed after failed advisory unlock")
		}

		// Because the failed unlock closed the original session, Postgres releases
		// the session-scoped advisory lock as soon as the closed backend exits.
		// Poll briefly to account for asynchronous server-side EOF teardown.
		deadline := time.Now().Add(2 * time.Second)
		for {
			otherAcquired, err = otherQ.TryAcquireAdvisoryLock(ctx, advLock.key)
			if err != nil {
				t.Fatalf("TryAcquireAdvisoryLock(otherConn after failed unlock): %v", err)
			}
			if otherAcquired {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("TryAcquireAdvisoryLock(otherConn after failed unlock) stayed false after original connection closed")
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err := otherQ.ReleaseAdvisoryLock(ctx, advLock.key); err != nil {
			t.Fatalf("ReleaseAdvisoryLock(otherConn): %v", err)
		}
	})
}
