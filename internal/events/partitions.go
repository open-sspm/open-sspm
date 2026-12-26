package events

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/open-sspm/open-sspm/internal/db"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

type PartitionManager struct {
	db Beginner
}

type PartitionMaintenanceConfig struct {
	Now           func() time.Time
	FutureDays    int32
	RetentionDays int32
}

type PartitionMaintenanceResult struct {
	EnsuredStart time.Time
	EnsuredEnd   time.Time
	Dropped      int
}

func NewPartitionManager(db Beginner) *PartitionManager {
	return &PartitionManager{db: db}
}

func (m *PartitionManager) MaintainDailyPartitions(ctx context.Context, cfg PartitionMaintenanceConfig) (PartitionMaintenanceResult, error) {
	if m == nil || m.db == nil {
		return PartitionMaintenanceResult{}, fmt.Errorf("event partition manager is not configured")
	}
	now := time.Now
	if cfg.Now != nil {
		now = cfg.Now
	}
	// Partition names and bounds use UTC, including across local clock changes.
	current := utcDay(now())
	if cfg.FutureDays <= 0 {
		cfg.FutureDays = 7
	}
	if cfg.RetentionDays <= 0 {
		cfg.RetentionDays = 90
	}

	start := current.AddDate(0, 0, -1)
	end := current.AddDate(0, 0, int(cfg.FutureDays))
	if err := m.EnsureDailyPartitions(ctx, start, end); err != nil {
		return PartitionMaintenanceResult{}, err
	}
	dropped, err := m.DropExpiredDailyPartitions(ctx, current.AddDate(0, 0, -int(cfg.RetentionDays)))
	if err != nil {
		return PartitionMaintenanceResult{}, err
	}
	return PartitionMaintenanceResult{
		EnsuredStart: start,
		EnsuredEnd:   end,
		Dropped:      dropped,
	}, nil
}

func (m *PartitionManager) EnsureDailyPartitions(ctx context.Context, start, end time.Time) error {
	if m == nil || m.db == nil {
		return fmt.Errorf("event partition manager is not configured")
	}
	start = utcDay(start)
	end = utcDay(end)
	if end.Before(start) {
		return fmt.Errorf("partition end %s is before start %s", end.Format(time.DateOnly), start.Format(time.DateOnly))
	}
	for day := start; !day.After(end); day = day.AddDate(0, 0, 1) {
		next := day.AddDate(0, 0, 1)
		err := m.withPartitionLock(ctx, func(tx pgx.Tx) error {
			if err := createDailyPartition(ctx, tx, "events", day, next); err != nil {
				return err
			}
			return createDailyPartition(ctx, tx, "event_targets", day, next)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (m *PartitionManager) DropExpiredDailyPartitions(ctx context.Context, cutoff time.Time) (int, error) {
	if m == nil || m.db == nil {
		return 0, fmt.Errorf("event partition manager is not configured")
	}
	if cutoff.IsZero() {
		return 0, fmt.Errorf("event partition drop cutoff is required")
	}
	cutoff = utcDay(cutoff)
	dropped := 0
	// Commit one day at a time so a backlog does not hold DDL locks across days.
	for {
		var count int
		err := m.withPartitionLock(ctx, func(tx pgx.Tx) error {
			var err error
			count, err = dropOldestExpiredDay(ctx, tx, cutoff)
			return err
		})
		if err != nil || count == 0 {
			return dropped, err
		}
		dropped += count
	}
}

// Every worker schedules maintenance. Serialize the catalog check and DDL
// for each day, allowing normal reads and writes until the DDL needs its lock.
func (m *PartitionManager) withPartitionLock(ctx context.Context, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, m.db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "LOCK TABLE ONLY events IN SHARE UPDATE EXCLUSIVE MODE"); err != nil {
			return fmt.Errorf("lock event partition maintenance: %w", err)
		}
		return fn(tx)
	})
}

func dropOldestExpiredDay(ctx context.Context, tx pgx.Tx, cutoff time.Time) (int, error) {
	day, err := oldestExpiredDay(ctx, tx, cutoff)
	if err != nil || day.start.IsZero() {
		return 0, err
	}
	if day.events != "" {
		if err := gen.New(tx).ClearEventPartitionReferences(ctx, gen.ClearEventPartitionReferencesParams{
			DayStart: db.Timestamptz(day.start),
			DayEnd:   db.Timestamptz(day.start.AddDate(0, 0, 1)),
		}); err != nil {
			return 0, fmt.Errorf("clear references for %s: %w", day.events, err)
		}
	}

	// Writers insert into events before event_targets. Take the lock needed by
	// DETACH in that same order, after the bulk reference cleanup.
	if day.events != "" && day.targets != "" {
		if _, err := tx.Exec(ctx, "LOCK TABLE ONLY events IN ACCESS EXCLUSIVE MODE"); err != nil {
			return 0, fmt.Errorf("lock events for detach: %w", err)
		}
	}

	dropped := 0
	if day.targets != "" {
		if _, err := tx.Exec(ctx, "DROP TABLE "+day.targets); err != nil {
			return 0, fmt.Errorf("drop %s: %w", day.targets, err)
		}
		dropped++
	}
	if day.events != "" {
		// Detach first to preserve the foreign keys on the parent table.
		if _, err := tx.Exec(ctx, "ALTER TABLE events DETACH PARTITION "+day.events); err != nil {
			return 0, fmt.Errorf("detach %s: %w", day.events, err)
		}
		if _, err := tx.Exec(ctx, "DROP TABLE "+day.events); err != nil {
			return 0, fmt.Errorf("drop %s: %w", day.events, err)
		}
		dropped++
	}
	return dropped, nil
}

func createDailyPartition(ctx context.Context, tx pgx.Tx, parent string, start, end time.Time) error {
	name := fmt.Sprintf("%s_%s", parent, start.Format("20060102"))
	stmt := fmt.Sprintf(
		"CREATE TABLE IF NOT EXISTS %s PARTITION OF %s FOR VALUES FROM (TIMESTAMPTZ '%s') TO (TIMESTAMPTZ '%s')",
		pgx.Identifier{name}.Sanitize(),
		pgx.Identifier{parent}.Sanitize(),
		start.Format("2006-01-02 15:04:05-07"),
		end.Format("2006-01-02 15:04:05-07"),
	)
	if _, err := tx.Exec(ctx, stmt); err != nil {
		return fmt.Errorf("create %s partition for %s: %w", parent, start.Format(time.DateOnly), err)
	}
	return nil
}

type partitionDay struct {
	start           time.Time
	events, targets string
}

func oldestExpiredDay(ctx context.Context, tx pgx.Tx, cutoff time.Time) (partitionDay, error) {
	var oldest partitionDay
	rows, err := tx.Query(ctx, `
SELECT parent.relname, ns.nspname, child.relname
FROM pg_inherits
JOIN pg_class parent ON parent.oid = pg_inherits.inhparent
JOIN pg_class child ON child.oid = pg_inherits.inhrelid
JOIN pg_namespace ns ON ns.oid = child.relnamespace
WHERE parent.oid IN ('events'::regclass, 'event_targets'::regclass)
  AND parent.relnamespace = child.relnamespace
  AND child.relispartition
`)
	if err != nil {
		return oldest, fmt.Errorf("list event partitions: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var parent, schema, child string
		if err := rows.Scan(&parent, &schema, &child); err != nil {
			return oldest, fmt.Errorf("scan event partition: %w", err)
		}
		day, ok := parseDailyPartitionDay(parent, child)
		if !ok || !day.Before(cutoff) || (!oldest.start.IsZero() && day.After(oldest.start)) {
			continue
		}
		if !day.Equal(oldest.start) {
			oldest = partitionDay{start: day}
		}
		name := pgx.Identifier{schema, child}.Sanitize()
		if parent == "events" {
			oldest.events = name
		} else {
			oldest.targets = name
		}
	}
	return oldest, rows.Err()
}

func parseDailyPartitionDay(parent, name string) (time.Time, bool) {
	prefix := parent + "_"
	if !strings.HasPrefix(name, prefix) {
		return time.Time{}, false
	}
	suffix := strings.TrimPrefix(name, prefix)
	if len(suffix) != len("20060102") {
		return time.Time{}, false
	}
	day, err := time.ParseInLocation("20060102", suffix, time.UTC)
	if err != nil {
		return time.Time{}, false
	}
	return utcDay(day), true
}

func utcDay(t time.Time) time.Time {
	if t.IsZero() {
		t = time.Now()
	}
	year, month, day := t.UTC().Date()
	return time.Date(year, month, day, 0, 0, 0, 0, time.UTC)
}
