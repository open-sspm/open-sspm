package tail

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	canonevents "github.com/open-sspm/open-sspm/internal/events"
	"github.com/open-sspm/open-sspm/internal/records"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

func TestRunWatermarkTailValidation(t *testing.T) {
	t.Parallel()

	baseSpec := WatermarkTailSpec[string]{
		SourceKind:       "aws",
		SourceName:       "prod",
		Resource:         "cloudtrail_lookup",
		Label:            "aws cloudtrail",
		ResourceErrLabel: "aws",
	}

	if err := RunWatermarkTail(context.Background(), nil, &pgxpool.Pool{}, nil, baseSpec); err == nil || err.Error() != "aws cloudtrail tail requires queries" {
		t.Fatalf("nil queries err = %v, want queries required error", err)
	}
	if err := RunWatermarkTail(context.Background(), &gen.Queries{}, nil, nil, baseSpec); err == nil || err.Error() != "aws cloudtrail tail requires database pool" {
		t.Fatalf("nil pool err = %v, want pool required error", err)
	}

	disabledSpec := baseSpec
	disabledSpec.Disabled = true
	if err := RunWatermarkTail(context.Background(), &gen.Queries{}, &pgxpool.Pool{}, nil, disabledSpec); err != nil {
		t.Fatalf("disabled spec err = %v, want nil", err)
	}

	scopedCtx := registry.WithResourceScope(context.Background(), "other_resource")
	if err := RunWatermarkTail(scopedCtx, &gen.Queries{}, &pgxpool.Pool{}, nil, baseSpec); err == nil || err.Error() != `aws tail resource "other_resource" is not supported` {
		t.Fatalf("unsupported resource err = %v, want unsupported resource error", err)
	}
}

func TestWatermarkTailSince(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.May, 16, 12, 0, 0, 0, time.UTC)
	wm := time.Date(2026, time.May, 16, 11, 50, 0, 0, time.UTC)

	got := watermarkTailSince(gen.ConnectorCursorState{
		Watermark: pgtype.Timestamptz{Time: wm, Valid: true},
	}, now, 15*time.Minute, 2*time.Minute)
	want := wm.Add(-2 * time.Minute)
	if !got.Equal(want) {
		t.Fatalf("watermarkTailSince(valid) = %v, want %v", got, want)
	}

	gotDefault := watermarkTailSince(gen.ConnectorCursorState{}, now, 0, 5*time.Minute)
	wantDefault := now.Add(-defaultWatermarkTailLookback)
	if !gotDefault.Equal(wantDefault) {
		t.Fatalf("watermarkTailSince(empty) = %v, want %v", gotDefault, wantDefault)
	}
}

func TestTruncateTailMessage(t *testing.T) {
	t.Parallel()

	if got := truncateTailMessage(nil); got != "" {
		t.Fatalf("truncateTailMessage(nil) = %q, want empty", got)
	}
	if got := truncateTailMessage(errors.New("  boom  ")); got != "boom" {
		t.Fatalf("truncateTailMessage(short) = %q, want boom", got)
	}

	// Prefix with 2047 ASCII bytes followed by a 3-byte UTF-8 rune so byte 2048
	// falls mid-rune. Truncation must keep valid UTF-8 and not exceed 2048 bytes.
	longUTF8 := strings.Repeat("a", 2047) + "€tail"
	got := truncateTailMessage(errors.New(longUTF8))
	if len(got) > 2048 {
		t.Fatalf("len(truncated) = %d, want <= 2048", len(got))
	}
	if !utf8.ValidString(got) {
		t.Fatalf("truncated string is invalid UTF-8")
	}
	if got != strings.Repeat("a", 2047) {
		t.Fatalf("unexpected truncated prefix length %d", len(got))
	}
}

type stubTailEvent struct {
	id         string
	occurredAt time.Time
	ignore     bool
	convertErr error
}

func stubCanonicalRecord(sourceKind, sourceName, channel string, ev stubTailEvent) records.EventRecord {
	return records.EventRecord{
		Source:          records.SourceRef{Kind: sourceKind, Name: sourceName},
		Channel:         channel,
		ProviderEventID: ev.id,
		DedupeKeyValue:  "provider:" + ev.id,
		EventType:       "test.event",
		Category:        "test.audit",
		Action:          "action",
		OccurredAt:      ev.occurredAt,
		ObservedAt:      ev.occurredAt,
		Actor:           records.ActorRef{Kind: "test_actor", ID: "actor-1"},
		Raw:             map[string]any{"id": ev.id},
	}
}

func TestRunWatermarkTailLifecycleAndOverlapDedupe(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "tail_runner_lifecycle"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		q := gen.New(pool)

		t1 := time.Date(2026, time.May, 16, 12, 0, 0, 0, time.UTC)
		t2 := t1.Add(2 * time.Minute)
		var events []registry.Event
		report := func(ev registry.Event) { events = append(events, ev) }

		makeSpec := func(trackIgnored bool, items []stubTailEvent, seenSince *time.Time) WatermarkTailSpec[stubTailEvent] {
			return WatermarkTailSpec[stubTailEvent]{
				SourceKind:       "aws",
				SourceName:       "prod",
				Resource:         "cloudtrail_lookup",
				Channel:          "cloudtrail_tail",
				DefaultLookback:  15 * time.Minute,
				Overlap:          5 * time.Minute,
				TrackIgnored:     trackIgnored,
				Label:            "aws cloudtrail",
				ResourceErrLabel: "aws",
				Stage:            "tail-cloudtrail",
				StartMessage:     "tailing events",
				ListErrPrefix:    "list events",
				WriteErrPrefix:   "write events",
				CompleteFormat:   "tailed %d events since %s",
				LogCompleteMsg:   "tail complete",
				List: func(_ context.Context, since time.Time) ([]stubTailEvent, error) {
					if seenSince != nil {
						*seenSince = since
					}
					return items, nil
				},
				Convert: func(ev stubTailEvent) (WatermarkEventResult, error) {
					if ev.convertErr != nil {
						return WatermarkEventResult{}, ev.convertErr
					}
					res := WatermarkEventResult{
						ProviderEventID: ev.id,
						OccurredAt:      ev.occurredAt,
						Ignore:          ev.ignore,
					}
					if !ev.ignore {
						res.Record = stubCanonicalRecord("aws", "prod", "cloudtrail_tail", ev)
					}
					return res, nil
				},
			}
		}

		// Run 1: TrackIgnored=false writes two events sharing the exact same timestamp;
		// last_provider_event_id must tie-break to the later event ("evt-1b") and omit "ignored".
		if err := RunWatermarkTail(ctx, q, pool, report, makeSpec(false, []stubTailEvent{
			{id: "evt-1a", occurredAt: t1},
			{id: "evt-1b", occurredAt: t1},
		}, nil)); err != nil {
			t.Fatalf("RunWatermarkTail(run1) err = %v", err)
		}
		if len(events) != 2 || events[0].Current != 0 || events[1].Current != 1 {
			t.Fatalf("unexpected progress events: %+v", events)
		}

		cursor1, err := q.GetConnectorCursorState(ctx, gen.GetConnectorCursorStateParams{
			SourceKind: "aws",
			SourceName: "prod",
			Resource:   "cloudtrail_lookup",
		})
		if err != nil {
			t.Fatalf("GetConnectorCursorState(run1) err = %v", err)
		}
		if !cursor1.Watermark.Valid || !cursor1.Watermark.Time.Equal(t1) || cursor1.LastProviderEventID != "evt-1b" {
			t.Fatalf("unexpected cursor1: %+v", cursor1)
		}
		var cursor1Payload map[string]any
		if err := json.Unmarshal(cursor1.CursorJson, &cursor1Payload); err != nil {
			t.Fatalf("unmarshal cursor1 json: %v", err)
		}
		if _, hasIgnored := cursor1Payload["ignored"]; hasIgnored {
			t.Fatalf("cursor1 json unexpectedly has ignored key: %v", cursor1Payload)
		}

		// Mark needs_full_resync=true before Run 2 so we verify a successful tail clears it.
		if _, err := pool.Exec(ctx, `
			UPDATE connector_cursor_state
			SET needs_full_resync = true
			WHERE source_kind = 'aws' AND source_name = 'prod' AND resource = 'cloudtrail_lookup'
		`); err != nil {
			t.Fatalf("mark needs_full_resync: %v", err)
		}

		// Run 2: TrackIgnored=true receives overlap since, deduplicates evt-1a, ignores evt-2,
		// clears needs_full_resync, and advances watermark + last_provider_event_id to evt-2.
		var run2Since time.Time
		if err := RunWatermarkTail(ctx, q, pool, report, makeSpec(true, []stubTailEvent{
			{id: "evt-1a", occurredAt: t1},
			{id: "evt-2", occurredAt: t2, ignore: true},
		}, &run2Since)); err != nil {
			t.Fatalf("RunWatermarkTail(run2) err = %v", err)
		}
		if !run2Since.Equal(t1.Add(-5 * time.Minute)) {
			t.Fatalf("run2 since = %v, want %v", run2Since, t1.Add(-5*time.Minute))
		}

		cursor2, err := q.GetConnectorCursorState(ctx, gen.GetConnectorCursorStateParams{
			SourceKind: "aws",
			SourceName: "prod",
			Resource:   "cloudtrail_lookup",
		})
		if err != nil {
			t.Fatalf("GetConnectorCursorState(run2) err = %v", err)
		}
		if !cursor2.Watermark.Valid || !cursor2.Watermark.Time.Equal(t2) || cursor2.LastProviderEventID != "evt-2" || cursor2.NeedsFullResync {
			t.Fatalf("unexpected cursor2: %+v", cursor2)
		}
		var cursor2Payload map[string]any
		if err := json.Unmarshal(cursor2.CursorJson, &cursor2Payload); err != nil {
			t.Fatalf("unmarshal cursor2 json: %v", err)
		}
		if cursor2Payload["ignored"] != float64(1) || cursor2Payload["duplicates"] != float64(1) || cursor2Payload["written"] != float64(0) {
			t.Fatalf("unexpected cursor2 json: %v", cursor2Payload)
		}

		var run1StatsRaw, run2StatsRaw []byte
		rows, err := pool.Query(ctx, `
			SELECT stats
			FROM sync_runs
			WHERE source_kind = 'aws' AND source_name = 'prod' AND run_mode = 'tail' AND status = 'success'
			ORDER BY id ASC
		`)
		if err != nil {
			t.Fatalf("query sync_runs stats: %v", err)
		}
		defer rows.Close()
		var statsRows [][]byte
		for rows.Next() {
			var b []byte
			if err := rows.Scan(&b); err != nil {
				t.Fatalf("scan stats: %v", err)
			}
			statsRows = append(statsRows, b)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("iterate stats: %v", err)
		}
		if len(statsRows) != 2 {
			t.Fatalf("len(statsRows) = %d, want 2", len(statsRows))
		}
		run1StatsRaw, run2StatsRaw = statsRows[0], statsRows[1]

		var run1Stats, run2Stats map[string]any
		if err := json.Unmarshal(run1StatsRaw, &run1Stats); err != nil {
			t.Fatalf("unmarshal run1 stats: %v", err)
		}
		counts1, _ := run1Stats["counts"].(map[string]any)
		if _, hasIgnored := counts1["ignored"]; hasIgnored {
			t.Fatalf("run1 counts unexpectedly has ignored key: %v", counts1)
		}
		if err := json.Unmarshal(run2StatsRaw, &run2Stats); err != nil {
			t.Fatalf("unmarshal run2 stats: %v", err)
		}
		counts2, _ := run2Stats["counts"].(map[string]any)
		if counts2["ignored"] != float64(1) || counts2["duplicates"] != float64(1) {
			t.Fatalf("unexpected run2 counts: %v", counts2)
		}
	})
}

func TestTailWatermarkWithCursorErrorsAndMonotonicWatermark(t *testing.T) {
	testdb.WithDatabase(t, testdb.Options{NamePrefix: "tail_runner_errors"}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		q := gen.New(pool)

		runID, err := registry.StartSyncRunWithMode(ctx, q, "datadog", "datadoghq.com", registry.RunModeTail)
		if err != nil {
			t.Fatalf("StartSyncRunWithMode: %v", err)
		}

		baseSpec := WatermarkTailSpec[stubTailEvent]{
			SourceKind:      "datadog",
			SourceName:      "datadoghq.com",
			Resource:        "audit_logs",
			Channel:         "audit_logs_tail",
			DefaultLookback: 15 * time.Minute,
			Overlap:         5 * time.Minute,
			ListErrPrefix:   "datadog list audit events",
			WriteErrPrefix:  "write canonical Datadog audit events",
			Convert: func(ev stubTailEvent) (WatermarkEventResult, error) {
				if ev.convertErr != nil {
					return WatermarkEventResult{}, ev.convertErr
				}
				return WatermarkEventResult{
					ProviderEventID: ev.id,
					OccurredAt:      ev.occurredAt,
					Record:          stubCanonicalRecord("datadog", "datadoghq.com", "audit_logs_tail", ev),
				}, nil
			},
		}

		// 1. Partial conversion failure flushes earlier valid event and records error without advancing cursor.
		t1 := time.Date(2026, time.May, 16, 12, 0, 0, 0, time.UTC)
		specPartial := baseSpec
		specPartial.List = func(context.Context, time.Time) ([]stubTailEvent, error) {
			return []stubTailEvent{
				{id: "evt-ok", occurredAt: t1},
				{id: "evt-bad", occurredAt: t1.Add(time.Minute), convertErr: errors.New("bad json")},
			}, nil
		}
		stats, err := TailWatermarkWithCursor(ctx, pool, runID, specPartial)
		if err == nil || !strings.Contains(err.Error(), "bad json") {
			t.Fatalf("partial failure err = %v, want bad json", err)
		}
		if stats.Fetched != 2 || stats.Written != 1 {
			t.Fatalf("partial failure stats = %+v, want fetched=2 written=1", stats)
		}
		cursor, err := q.GetConnectorCursorState(ctx, gen.GetConnectorCursorStateParams{
			SourceKind: "datadog",
			SourceName: "datadoghq.com",
			Resource:   "audit_logs",
		})
		if err != nil {
			t.Fatalf("GetConnectorCursorState(partial): %v", err)
		}
		if cursor.Watermark.Valid || cursor.LastSuccessAt.Valid || cursor.LastError != "bad json" {
			t.Fatalf("unexpected cursor after partial failure: %+v", cursor)
		}

		// 2. List failure records wrapped error without advancing cursor.
		specListErr := baseSpec
		specListErr.List = func(context.Context, time.Time) ([]stubTailEvent, error) {
			return nil, errors.New("upstream 503")
		}
		if _, err := TailWatermarkWithCursor(ctx, pool, runID, specListErr); err == nil || !strings.Contains(err.Error(), "datadog list audit events since") {
			t.Fatalf("list failure err = %v, want wrapped list error", err)
		}

		// 3. Empty poll advances watermark to attemptedAt; subsequent older overlap event does not regress watermark.
		specEmpty := baseSpec
		specEmpty.List = func(context.Context, time.Time) ([]stubTailEvent, error) { return nil, nil }
		emptyStats, err := TailWatermarkWithCursor(ctx, pool, runID, specEmpty)
		if err != nil {
			t.Fatalf("empty poll err = %v", err)
		}
		if emptyStats.Watermark.IsZero() {
			t.Fatalf("expected non-zero watermark on empty poll")
		}

		specOlder := baseSpec
		specOlder.List = func(context.Context, time.Time) ([]stubTailEvent, error) {
			return []stubTailEvent{{id: "evt-old", occurredAt: t1}}, nil
		}
		olderStats, err := TailWatermarkWithCursor(ctx, pool, runID, specOlder)
		if err != nil {
			t.Fatalf("older overlap poll err = %v", err)
		}
		if olderStats.Watermark.Before(emptyStats.Watermark) {
			t.Fatalf("watermark regressed: got %v < prev %v", olderStats.Watermark, emptyStats.Watermark)
		}
		// 4. RunWatermarkTail failure records sync_runs status='error' and error_kind='api'.
		specRunErr := baseSpec
		specRunErr.Label = "datadog audit"
		specRunErr.ResourceErrLabel = "datadog"
		specRunErr.Stage = "tail-audit-logs"
		specRunErr.StartMessage = "tailing Datadog Audit Logs"
		specRunErr.List = func(context.Context, time.Time) ([]stubTailEvent, error) {
			return nil, errors.New("upstream 502")
		}
		if err := RunWatermarkTail(ctx, q, pool, nil, specRunErr); err == nil || !strings.Contains(err.Error(), "upstream 502") {
			t.Fatalf("RunWatermarkTail(list err) = %v, want upstream 502", err)
		}
		recentRuns, err := q.ListRecentFinishedSyncRunsBySource(ctx, gen.ListRecentFinishedSyncRunsBySourceParams{
			SourceKind: "datadog",
			SourceName: "datadoghq.com",
			RunMode:    string(registry.RunModeTail),
			Limit:      1,
		})
		if err != nil || len(recentRuns) != 1 {
			t.Fatalf("ListRecentFinishedSyncRunsBySource() = %+v, err=%v", recentRuns, err)
		}
		if recentRuns[0].Status != registry.SyncStatusError || recentRuns[0].ErrorKind != registry.SyncErrorKindAPI {
			t.Fatalf("failed sync run = (status=%q error_kind=%q), want (%q, %q)", recentRuns[0].Status, recentRuns[0].ErrorKind, registry.SyncStatusError, registry.SyncErrorKindAPI)
		}

		// 5. RunWatermarkTail DB write failure records error_kind='db' (BUG030).
		specWriteErr := specRunErr
		specWriteErr.List = func(context.Context, time.Time) ([]stubTailEvent, error) {
			return []stubTailEvent{{id: "evt-db-fail", occurredAt: t1.Add(time.Minute)}}, nil
		}
		specWriteErr.WriteBatch = func(context.Context, *pgxpool.Pool, []records.EventRecord) ([]canonevents.WriteResult, error) {
			return nil, errors.New("db write exploded")
		}
		if err := RunWatermarkTail(ctx, q, pool, nil, specWriteErr); err == nil || !strings.Contains(err.Error(), "db write exploded") {
			t.Fatalf("RunWatermarkTail(write err) = %v, want db write exploded", err)
		}
		recentRuns, err = q.ListRecentFinishedSyncRunsBySource(ctx, gen.ListRecentFinishedSyncRunsBySourceParams{
			SourceKind: "datadog",
			SourceName: "datadoghq.com",
			RunMode:    string(registry.RunModeTail),
			Limit:      1,
		})
		if err != nil || len(recentRuns) != 1 {
			t.Fatalf("ListRecentFinishedSyncRunsBySource(write err) = %+v, err=%v", recentRuns, err)
		}
		if recentRuns[0].ErrorKind != registry.SyncErrorKindDB {
			t.Fatalf("write failure error_kind = %q, want %q", recentRuns[0].ErrorKind, registry.SyncErrorKindDB)
		}

		// 6. Canceled list context still commits cursor error via detached context (BUG026).
		cancelCtx, cancel := context.WithCancel(ctx)
		specCancel := baseSpec
		specCancel.List = func(context.Context, time.Time) ([]stubTailEvent, error) {
			cancel()
			return nil, context.Canceled
		}
		if _, err := TailWatermarkWithCursor(cancelCtx, pool, runID, specCancel); !errors.Is(err, context.Canceled) {
			t.Fatalf("TailWatermarkWithCursor(canceled) err = %v, want context.Canceled", err)
		}
		cursor, err = q.GetConnectorCursorState(ctx, gen.GetConnectorCursorStateParams{
			SourceKind: "datadog",
			SourceName: "datadoghq.com",
			Resource:   "audit_logs",
		})
		if err != nil {
			t.Fatalf("GetConnectorCursorState(after cancel): %v", err)
		}
		if !strings.Contains(cursor.LastError, "context canceled") {
			t.Fatalf("cursor.LastError = %q, want persisted context canceled error", cursor.LastError)
		}

		// 7. Cursor lock contention during commitError must NOT misclassify a real API failure as canceled.
		txLock, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("Begin(lock tx): %v", err)
		}
		var locked int
		if err := txLock.QueryRow(ctx, `
			SELECT 1 FROM connector_cursor_state
			WHERE source_kind = 'datadog' AND source_name = 'datadoghq.com' AND resource = 'audit_logs'
			FOR UPDATE
		`).Scan(&locked); err != nil {
			_ = txLock.Rollback(ctx)
			t.Fatalf("lock cursor row: %v", err)
		}
		// Release the cursor lock after 150ms while List fails with a 401 API error.
		// Because commitError uses the live parent ctx (no artificial short timeout), it waits,
		// persists the API error, and RunWatermarkTail records status='error', error_kind='api'.
		go func() {
			time.Sleep(150 * time.Millisecond)
			_ = txLock.Rollback(context.Background())
		}()
		specLockContention := specRunErr
		specLockContention.List = func(context.Context, time.Time) ([]stubTailEvent, error) {
			return nil, errors.New("upstream 401 unauthorized")
		}
		runErr := RunWatermarkTail(ctx, q, pool, nil, specLockContention)
		if runErr == nil || !strings.Contains(runErr.Error(), "upstream 401 unauthorized") {
			t.Fatalf("RunWatermarkTail(lock contention) = %v, want upstream 401 unauthorized", runErr)
		}
		if errors.Is(runErr, context.DeadlineExceeded) {
			t.Fatalf("unexpected DeadlineExceeded on API failure under lock contention")
		}
		recentRuns, err = q.ListRecentFinishedSyncRunsBySource(ctx, gen.ListRecentFinishedSyncRunsBySourceParams{
			SourceKind: "datadog",
			SourceName: "datadoghq.com",
			RunMode:    string(registry.RunModeTail),
			Limit:      1,
		})
		if err != nil || len(recentRuns) != 1 {
			t.Fatalf("ListRecentFinishedSyncRunsBySource(lock contention) = %+v, err=%v", recentRuns, err)
		}
		if recentRuns[0].Status != registry.SyncStatusError || recentRuns[0].ErrorKind != registry.SyncErrorKindAPI {
			t.Fatalf("lock-contention run = (status=%q error_kind=%q), want (%q, %q)", recentRuns[0].Status, recentRuns[0].ErrorKind, registry.SyncStatusError, registry.SyncErrorKindAPI)
		}

		// 8. Even when commitError itself fails (lock timeout), RunWatermarkTail preserves cause and error_kind='api'.
		txHold, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("Begin(hold tx): %v", err)
		}
		defer txHold.Rollback(context.Background())
		if err := txHold.QueryRow(ctx, `
			SELECT 1 FROM connector_cursor_state
			WHERE source_kind = 'datadog' AND source_name = 'datadoghq.com' AND resource = 'audit_logs'
			FOR UPDATE
		`).Scan(&locked); err != nil {
			t.Fatalf("hold cursor row: %v", err)
		}
		shortLockCfg := pool.Config().Copy()
		shortLockCfg.ConnConfig.RuntimeParams["lock_timeout"] = "50ms"
		shortLockPool, err := pgxpool.NewWithConfig(ctx, shortLockCfg)
		if err != nil {
			t.Fatalf("pgxpool.NewWithConfig(short lock_timeout): %v", err)
		}
		defer shortLockPool.Close()

		lockFailErr := RunWatermarkTail(ctx, q, shortLockPool, nil, specLockContention)
		if lockFailErr == nil || !strings.Contains(lockFailErr.Error(), "upstream 401 unauthorized") || !strings.Contains(lockFailErr.Error(), "record cursor error") {
			t.Fatalf("RunWatermarkTail(lock fail) = %v, want API cause + record cursor error context", lockFailErr)
		}
		if errors.Is(lockFailErr, context.DeadlineExceeded) || errors.Is(lockFailErr, context.Canceled) {
			t.Fatalf("lock failure must not match context cancellation/timeout: %v", lockFailErr)
		}
		recentRuns, err = q.ListRecentFinishedSyncRunsBySource(ctx, gen.ListRecentFinishedSyncRunsBySourceParams{
			SourceKind: "datadog",
			SourceName: "datadoghq.com",
			RunMode:    string(registry.RunModeTail),
			Limit:      1,
		})
		if err != nil || len(recentRuns) != 1 {
			t.Fatalf("ListRecentFinishedSyncRunsBySource(lock fail) = %+v, err=%v", recentRuns, err)
		}
		if recentRuns[0].Status != registry.SyncStatusError || recentRuns[0].ErrorKind != registry.SyncErrorKindAPI {
			t.Fatalf("lock-fail run = (status=%q error_kind=%q), want (%q, %q)", recentRuns[0].Status, recentRuns[0].ErrorKind, registry.SyncStatusError, registry.SyncErrorKindAPI)
		}
	})
}
