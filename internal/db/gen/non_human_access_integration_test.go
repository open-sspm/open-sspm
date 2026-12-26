package gen

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestNonHumanAccessWeeklyAdminReviewSessions(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries) {
		now := time.Now().UTC().Truncate(time.Second)
		cutoff := now.Add(-7 * 24 * time.Hour)
		adminUser := createNonHumanAccessAuthUser(t, ctx, q, "admin@example.com", "admin")
		oldAdminUser := createNonHumanAccessAuthUser(t, ctx, q, "old-admin@example.com", "admin")
		viewerUser := createNonHumanAccessAuthUser(t, ctx, q, "viewer@example.com", "viewer")

		if err := q.InsertNonHumanAccessEvent(ctx, InsertNonHumanAccessEventParams{
			AuthUserID:   adminUser,
			AuthUserRole: "admin",
			EventKind:    "inventory_view",
			OccurredAt:   validTimestamptz(now.Add(-24 * time.Hour)),
		}); err != nil {
			t.Fatalf("InsertNonHumanAccessEvent(admin recent): %v", err)
		}
		if err := q.InsertNonHumanAccessEvent(ctx, InsertNonHumanAccessEventParams{
			AuthUserID:   adminUser,
			AuthUserRole: "admin",
			EventKind:    "detail_open",
			OccurredAt:   validTimestamptz(now.Add(-2 * time.Hour)),
		}); err != nil {
			t.Fatalf("InsertNonHumanAccessEvent(admin second event): %v", err)
		}
		if err := q.InsertNonHumanAccessEvent(ctx, InsertNonHumanAccessEventParams{
			AuthUserID:   viewerUser,
			AuthUserRole: "viewer",
			EventKind:    "inventory_view",
			OccurredAt:   validTimestamptz(now.Add(-2 * time.Hour)),
		}); err != nil {
			t.Fatalf("InsertNonHumanAccessEvent(viewer): %v", err)
		}
		if err := q.InsertNonHumanAccessEvent(ctx, InsertNonHumanAccessEventParams{
			AuthUserID:   oldAdminUser,
			AuthUserRole: "admin",
			EventKind:    "inventory_view",
			OccurredAt:   validTimestamptz(cutoff.Add(-time.Microsecond)),
		}); err != nil {
			t.Fatalf("InsertNonHumanAccessEvent(admin old): %v", err)
		}

		for _, tc := range []struct {
			since time.Time
			want  int64
		}{
			{cutoff, 1},
			{cutoff.Add(-time.Microsecond), 2},
		} {
			got, err := q.GetNonHumanAccessMetrics(ctx, validTimestamptz(tc.since))
			if err != nil {
				t.Fatalf("GetNonHumanAccessMetrics(): %v", err)
			}
			if got != (GetNonHumanAccessMetricsRow{WeeklyAdminReviewSessions: tc.want}) {
				t.Fatalf("metrics since %v = %+v, want %d weekly sessions and zero inventory counts", tc.since, got, tc.want)
			}
		}
	})
}

func TestDiscoveryWatermarkFiltersSignalKindAndInventoryGrants(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries) {
		now := time.Now().UTC().Truncate(time.Second)
		signInAt := now.Add(-3 * time.Hour)
		runID := insertSyncRun(t, ctx, pool, "entra", "tenant-1")

		if _, err := q.UpsertSaaSAppsBulk(ctx, UpsertSaaSAppsBulkParams{
			CanonicalKeys:  []string{"app-1"},
			DisplayNames:   []string{"App One"},
			PrimaryDomains: []string{"app1.example.com"},
			VendorNames:    []string{"Vendor"},
			Categories:     []string{""},
			FirstSeenAts:   []pgtype.Timestamptz{validTimestamptz(signInAt)},
			LastSeenAts:    []pgtype.Timestamptz{validTimestamptz(now)},
		}); err != nil {
			t.Fatalf("UpsertSaaSAppsBulk(): %v", err)
		}
		if _, err := q.UpsertSaaSAppEventsBulkBySource(ctx, UpsertSaaSAppEventsBulkBySourceParams{
			SourceKind:        "entra",
			SourceName:        "tenant-1",
			CanonicalKeys:     []string{"app-1", "app-1", "app-1"},
			SignalKinds:       []string{"idp_sso", "oauth_grant", "oauth_grant"},
			EventExternalIds:  []string{"signin-1", "grant-1", "inventory:grant-2"},
			SourceAppIds:      []string{"sp-1", "sp-1", "sp-1"},
			SourceAppNames:    []string{"App One", "App One", "App One"},
			SourceAppDomains:  []string{"app1.example.com", "app1.example.com", "app1.example.com"},
			ActorExternalIds:  []string{"u1", "u1", "u1"},
			ActorEmails:       []string{"u1@example.com", "u1@example.com", "u1@example.com"},
			ActorDisplayNames: []string{"User One", "User One", "User One"},
			ObservedAts: []pgtype.Timestamptz{
				validTimestamptz(signInAt),
				validTimestamptz(now),
				validTimestamptz(now.Add(time.Minute)),
			},
			ScopesJsons: [][]byte{[]byte("[]"), []byte("[]"), []byte("[]")},
			RawJsons:    [][]byte{[]byte("{}"), []byte("{}"), []byte("{}")},
			SeenInRunID: runID,
		}); err != nil {
			t.Fatalf("UpsertSaaSAppEventsBulkBySource(): %v", err)
		}
		if _, err := q.PromoteSaaSAppEventsSeenInRunBySource(ctx, PromoteSaaSAppEventsSeenInRunBySourceParams{
			LastObservedRunID: runID,
			SourceKind:        "entra",
			SourceName:        "tenant-1",
		}); err != nil {
			t.Fatalf("PromoteSaaSAppEventsSeenInRunBySource(): %v", err)
		}

		// Sign-in watermark must ignore oauth_grant rows stamped with now.
		ssoLatest, err := q.GetLatestSaaSDiscoveryObservedAtBySourceAndSignalKind(ctx, GetLatestSaaSDiscoveryObservedAtBySourceAndSignalKindParams{
			SourceKind: "entra",
			SourceName: "tenant-1",
			SignalKind: "idp_sso",
		})
		if err != nil {
			t.Fatalf("GetLatestSaaSDiscoveryObservedAtBySourceAndSignalKind(): %v", err)
		}
		if !ssoLatest.Valid || !ssoLatest.Time.UTC().Equal(signInAt) {
			t.Fatalf("idp_sso watermark = %v, want %v", ssoLatest, signInAt)
		}

		// Generic discovery watermark must ignore synthetic inventory:* grants.
		genericLatest, err := q.GetLatestSaaSDiscoveryObservedAtBySource(ctx, GetLatestSaaSDiscoveryObservedAtBySourceParams{
			SourceKind: "entra",
			SourceName: "tenant-1",
		})
		if err != nil {
			t.Fatalf("GetLatestSaaSDiscoveryObservedAtBySource(): %v", err)
		}
		if !genericLatest.Valid || !genericLatest.Time.UTC().Equal(now) {
			t.Fatalf("generic watermark = %v, want %v (ignoring inventory:grant-2 at +1m)", genericLatest, now)
		}
	})
}

func createNonHumanAccessAuthUser(t *testing.T, ctx context.Context, q *Queries, email, role string) int64 {
	t.Helper()

	user, err := q.CreateAuthUser(ctx, CreateAuthUserParams{
		Email:        email,
		PasswordHash: "test-password-hash",
		Role:         role,
		IsActive:     true,
	})
	if err != nil {
		t.Fatalf("CreateAuthUser(%q): %v", email, err)
	}
	return user.ID
}
