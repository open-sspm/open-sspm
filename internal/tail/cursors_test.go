package tail

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
)

func TestNextWatermarkNeverMovesBackward(t *testing.T) {
	t.Parallel()

	prev := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	attempted := time.Date(2026, 5, 1, 10, 5, 0, 0, time.UTC)

	tests := []struct {
		name        string
		prev        pgtype.Timestamptz
		batchMax    time.Time
		attemptedAt time.Time
		want        time.Time
	}{
		{
			name:        "initial empty poll uses attemptedAt",
			prev:        pgtype.Timestamptz{},
			batchMax:    time.Time{},
			attemptedAt: attempted,
			want:        attempted,
		},
		{
			name:        "overlap-only delayed batch does not move cursor backward",
			prev:        pgtype.Timestamptz{Time: prev, Valid: true},
			batchMax:    prev.Add(-2 * time.Minute),
			attemptedAt: attempted,
			want:        prev,
		},
		{
			name:        "newer batch advances cursor to max event timestamp",
			prev:        pgtype.Timestamptz{Time: prev, Valid: true},
			batchMax:    prev.Add(3 * time.Minute),
			attemptedAt: attempted,
			want:        prev.Add(3 * time.Minute),
		},
		{
			name:        "empty poll advances cursor to attemptedAt",
			prev:        pgtype.Timestamptz{Time: prev, Valid: true},
			batchMax:    time.Time{},
			attemptedAt: attempted,
			want:        attempted,
		},
		{
			name:        "empty poll with backward clock skew keeps previous cursor",
			prev:        pgtype.Timestamptz{Time: prev, Valid: true},
			batchMax:    time.Time{},
			attemptedAt: prev.Add(-1 * time.Minute),
			want:        prev,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := NextWatermark(tt.prev, tt.batchMax, tt.attemptedAt); !got.Equal(tt.want) {
				t.Fatalf("NextWatermark() = %s, want %s", got.Format(time.RFC3339), tt.want.Format(time.RFC3339))
			}
		})
	}
}
