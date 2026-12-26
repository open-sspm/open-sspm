package db

import (
	"testing"
	"time"
)

func TestTimestamptzHelpers(t *testing.T) {
	t.Parallel()

	loc := time.FixedZone("UTC+2", 2*60*60)
	sample := time.Date(2026, time.May, 20, 14, 30, 0, 0, loc)
	wantUTC := time.Date(2026, time.May, 20, 12, 30, 0, 0, time.UTC)

	t.Run("Timestamptz", func(t *testing.T) {
		got := Timestamptz(sample)
		if !got.Valid || !got.Time.Equal(wantUTC) || got.Time.Location() != time.UTC {
			t.Fatalf("Timestamptz(sample) = %+v, want valid UTC %v", got, wantUTC)
		}
		gotZero := Timestamptz(time.Time{})
		if !gotZero.Valid || !gotZero.Time.IsZero() {
			t.Fatalf("Timestamptz(zero) = %+v, want valid zero time", gotZero)
		}
	})

	t.Run("OptionalTimestamptz", func(t *testing.T) {
		got := OptionalTimestamptz(sample)
		if !got.Valid || !got.Time.Equal(wantUTC) || got.Time.Location() != time.UTC {
			t.Fatalf("OptionalTimestamptz(sample) = %+v, want valid UTC %v", got, wantUTC)
		}
		gotZero := OptionalTimestamptz(time.Time{})
		if gotZero.Valid {
			t.Fatalf("OptionalTimestamptz(zero) = %+v, want invalid", gotZero)
		}
	})

	t.Run("TimestamptzOrNow", func(t *testing.T) {
		got := TimestamptzOrNow(sample)
		if !got.Valid || !got.Time.Equal(wantUTC) || got.Time.Location() != time.UTC {
			t.Fatalf("TimestamptzOrNow(sample) = %+v, want valid UTC %v", got, wantUTC)
		}
		before := time.Now().UTC().Add(-time.Second)
		gotZero := TimestamptzOrNow(time.Time{})
		after := time.Now().UTC().Add(time.Second)
		if !gotZero.Valid || gotZero.Time.Location() != time.UTC || gotZero.Time.Before(before) || gotZero.Time.After(after) {
			t.Fatalf("TimestamptzOrNow(zero) = %+v, want valid UTC near now", gotZero)
		}
	})
}
