package gen

import (
	"context"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestNonHumanAccessWeeklyAdminReviewSessions(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries, migrator *migrate.Migrate) {
		migrateUp(t, migrator)

		now := time.Now().UTC().Truncate(time.Second)
		adminUser := createNonHumanAccessAuthUser(t, ctx, q, "admin@example.com", "admin")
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
			AuthUserID:   adminUser,
			AuthUserRole: "admin",
			EventKind:    "inventory_view",
			OccurredAt:   validTimestamptz(now.Add(-9 * 24 * time.Hour)),
		}); err != nil {
			t.Fatalf("InsertNonHumanAccessEvent(admin old): %v", err)
		}

		weeklySessions, err := q.CountNonHumanAccessWeeklyAdminReviewSessions(ctx, validTimestamptz(now.Add(-7*24*time.Hour)))
		if err != nil {
			t.Fatalf("CountNonHumanAccessWeeklyAdminReviewSessions(): %v", err)
		}
		if weeklySessions != 1 {
			t.Fatalf("weekly sessions = %d want 1", weeklySessions)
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
