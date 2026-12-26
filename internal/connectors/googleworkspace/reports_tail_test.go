package googleworkspace

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/records"
	"github.com/open-sspm/open-sspm/internal/tail"
	"github.com/open-sspm/open-sspm/internal/testdb"
)

func TestGoogleWorkspaceActivityOutcome(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		eventName string
		eventType string
		want      records.Outcome
	}{
		{name: "login success", eventName: "login_success", eventType: "login", want: records.OutcomeSuccess},
		{name: "login failure", eventName: "login_failure", eventType: "login", want: records.OutcomeFailure},
		{name: "suspicious login", eventName: "suspicious_login", eventType: "login", want: records.OutcomeFailure},
		{name: "suspicious less secure", eventName: "suspicious_login_less_secure_app", eventType: "login", want: records.OutcomeFailure},
		{name: "logout is not success", eventName: "logout", eventType: "login", want: records.OutcomeUnknown},
		{name: "login challenge is not success", eventName: "login_challenge", eventType: "login", want: records.OutcomeUnknown},
		{name: "login verification is not success", eventName: "login_verification", eventType: "login", want: records.OutcomeUnknown},
		{name: "token authorize", eventName: "authorize", eventType: "access", want: records.OutcomeUnknown},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			act := WorkspaceActivity{
				Events: []WorkspaceActivityEvent{{Name: tc.eventName, Type: tc.eventType}},
			}
			if got := googleWorkspaceActivityOutcome(act); got != tc.want {
				t.Fatalf("googleWorkspaceActivityOutcome(%q, %q) = %q, want %q", tc.eventName, tc.eventType, got, tc.want)
			}
		})
	}

	// Multi-event activities evaluate all events rather than only the first event.
	challengeThenSuccess := WorkspaceActivity{
		Events: []WorkspaceActivityEvent{
			{Name: "login_verification", Type: "login"},
			{Name: "login_success", Type: "login"},
		},
	}
	if got := googleWorkspaceActivityOutcome(challengeThenSuccess); got != records.OutcomeSuccess {
		t.Fatalf("challenge+success outcome = %q, want %q", got, records.OutcomeSuccess)
	}
	successThenSuspicious := WorkspaceActivity{
		Events: []WorkspaceActivityEvent{
			{Name: "login_success", Type: "login"},
			{Name: "suspicious_login", Type: "login"},
		},
	}
	if got := googleWorkspaceActivityOutcome(successThenSuspicious); got != records.OutcomeFailure {
		t.Fatalf("success+suspicious outcome = %q, want %q", got, records.OutcomeFailure)
	}

	// Multi-event targets pair each event's client ID with its own app name and deduplicate repeats.
	var multiTarget WorkspaceActivity
	if err := json.Unmarshal([]byte(`{
		"actor":{"email":"alice@example.com","profileId":"u-1"},
		"events":[
			{"name":"authorize","parameters":[{"name":"client_id","value":"client-a"},{"name":"app_name","value":"App Alpha"}]},
			{"name":"authorize","parameters":[{"name":"client_id","value":"client-a"},{"name":"app_name","value":"App Alpha"}]},
			{"name":"authorize","parameters":[{"name":"client_id","value":"client-b"},{"name":"app_name","value":"App Beta"}]}
		]
	}`), &multiTarget); err != nil {
		t.Fatalf("unmarshal multiTarget: %v", err)
	}
	targets := googleWorkspaceActivityTargets(multiTarget)
	if len(targets) != 3 || targets[1].ID != "client-a" || targets[1].Name != "App Alpha" || targets[2].ID != "client-b" || targets[2].Name != "App Beta" {
		t.Fatalf("multi-event targets = %+v, want actor + deduplicated client-a/App Alpha + client-b/App Beta", targets)
	}
}

func withGoogleWorkspaceReportsTailDB(t *testing.T, namePrefix string, fn func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, sourceName string, runID int64, occurredAt time.Time)) {
	t.Helper()

	testdb.WithDatabase(t, testdb.Options{NamePrefix: namePrefix}, func(ctx context.Context, pool *pgxpool.Pool, migrator *migrate.Migrate) {
		testdb.MigrateUp(t, migrator)
		q := gen.New(pool)
		sourceName := "C0123"
		runID, err := registry.StartSyncRunWithMode(ctx, q, configstore.KindGoogleWorkspace, sourceName, registry.RunModeTail)
		if err != nil {
			t.Fatalf("StartSyncRun() err = %v", err)
		}
		fn(ctx, pool, q, sourceName, runID, time.Date(2026, time.May, 16, 12, 0, 0, 0, time.UTC))
	})
}

func TestGoogleWorkspaceReportsTailWritesCanonicalEventsAndAdvancesCursor(t *testing.T) {
	withGoogleWorkspaceReportsTailDB(t, "google_reports_tail", func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, sourceName string, runID int64, occurredAt time.Time) {
		activity := googleWorkspaceReportsActivityFixture(t, occurredAt)
		var requestedSince time.Time
		integration := &GoogleWorkspaceIntegration{
			customerID: sourceName,
			reportsActivityLister: func(_ context.Context, since time.Time) ([]WorkspaceActivity, error) {
				requestedSince = since
				return []WorkspaceActivity{activity, activity}, nil
			},
		}

		stats, err := tail.TailWatermarkWithCursor(ctx, pool, runID, integration.reportsTailSpec())
		if err != nil {
			t.Fatalf("TailWatermarkWithCursor() err = %v", err)
		}
		if requestedSince.IsZero() {
			t.Fatal("expected lister to receive a since watermark")
		}
		if stats.Fetched != 2 || stats.Written != 1 || stats.Duplicates != 1 {
			t.Fatalf("tail stats = %+v, want fetched=2 written=1 duplicates=1", stats)
		}

		var eventCount, targetCount, queueCount int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE source_kind = 'google_workspace' AND source_name = $1`, sourceName).Scan(&eventCount); err != nil {
			t.Fatalf("count canonical events: %v", err)
		}
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM event_targets`).Scan(&targetCount); err != nil {
			t.Fatalf("count event targets: %v", err)
		}
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM event_evaluation_queue`).Scan(&queueCount); err != nil {
			t.Fatalf("count event evaluation queue rows: %v", err)
		}
		if eventCount != 1 || targetCount != 2 || queueCount != 1 {
			t.Fatalf("counts = (events=%d targets=%d queue=%d), want (1, 2, 1)", eventCount, targetCount, queueCount)
		}

		cursor, err := q.GetConnectorCursorState(ctx, gen.GetConnectorCursorStateParams{
			SourceKind: configstore.KindGoogleWorkspace,
			SourceName: sourceName,
			Resource:   GoogleWorkspaceReportsTailResource,
		})
		if err != nil {
			t.Fatalf("GetConnectorCursorState() err = %v", err)
		}
		if !cursor.Watermark.Valid || !cursor.Watermark.Time.Equal(occurredAt) ||
			!cursor.LastRunID.Valid || cursor.LastRunID.Int64 != runID || cursor.LastProviderEventID == "" {
			t.Fatalf("unexpected cursor state: %+v", cursor)
		}
	})
}

func TestGoogleWorkspaceReportsTailDoesNotAdvanceCursorAfterPartialWriteFailure(t *testing.T) {
	withGoogleWorkspaceReportsTailDB(t, "google_reports_tail_failure", func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, sourceName string, runID int64, occurredAt time.Time) {
		good := googleWorkspaceReportsActivityFixture(t, occurredAt)
		bad := googleWorkspaceReportsActivityFixture(t, occurredAt.Add(time.Minute))
		bad.ID.UniqueQualifier = "activity-bad"
		bad.RawJSON = []byte(`{`)
		integration := &GoogleWorkspaceIntegration{
			customerID: sourceName,
			reportsActivityLister: func(_ context.Context, _ time.Time) ([]WorkspaceActivity, error) {
				return []WorkspaceActivity{good, bad}, nil
			},
		}

		stats, err := tail.TailWatermarkWithCursor(ctx, pool, runID, integration.reportsTailSpec())
		if err == nil {
			t.Fatalf("TailWatermarkWithCursor() err = nil, want bad raw JSON error")
		}
		if stats.Fetched != 2 || stats.Written != 1 {
			t.Fatalf("tail stats = %+v, want fetched=2 written=1 before failure", stats)
		}

		var eventCount int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE source_kind = 'google_workspace' AND source_name = $1`, sourceName).Scan(&eventCount); err != nil {
			t.Fatalf("count canonical events: %v", err)
		}
		if eventCount != 1 {
			t.Fatalf("event count = %d, want first event to remain durable", eventCount)
		}

		cursor, err := q.GetConnectorCursorState(ctx, gen.GetConnectorCursorStateParams{
			SourceKind: configstore.KindGoogleWorkspace,
			SourceName: sourceName,
			Resource:   GoogleWorkspaceReportsTailResource,
		})
		if err != nil {
			t.Fatalf("GetConnectorCursorState() err = %v", err)
		}
		if cursor.Watermark.Valid || cursor.LastSuccessAt.Valid || cursor.LastError == "" {
			t.Fatalf("unexpected failure cursor state: %+v", cursor)
		}
	})
}

func googleWorkspaceReportsActivityFixture(t *testing.T, occurredAt time.Time) WorkspaceActivity {
	t.Helper()

	raw := []byte(`{
		"id": {
			"time": "` + occurredAt.Format(time.RFC3339Nano) + `",
			"uniqueQualifier": "activity-1",
			"applicationName": "token",
			"customerId": "C0123"
		},
		"actor": {"email": "Alice@Example.com", "profileId": "u-1"},
		"ipAddress": "203.0.113.10",
		"events": [{
			"name": "authorize",
			"type": "access",
			"parameters": [
				{"name": "client_id", "value": "client-1"},
				{"name": "app_name", "value": "Payroll"}
			]
		}]
	}`)
	var activity WorkspaceActivity
	if err := json.Unmarshal(raw, &activity); err != nil {
		t.Fatalf("decode fixture: %v", err)
	}
	activity.RawJSON = raw
	return activity
}
