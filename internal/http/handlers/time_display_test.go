package handlers

import (
	"testing"
	"time"
)

func TestRelativeDateLabelsFollowUTCCalendar(t *testing.T) {
	now := time.Date(2026, time.December, 24, 23, 59, 0, 0, time.UTC)
	for _, tc := range []struct {
		offset time.Duration
		want   string
	}{
		{-23 * time.Hour, "today"},
		{2 * time.Minute, "in 1d"},
		{-24 * time.Hour, "1d ago"},
		{25 * time.Hour, "in 2d"},
	} {
		if got := relativeDateLabelAt(now, now.Add(tc.offset).In(time.FixedZone("west", -8*3600))); got != tc.want {
			t.Errorf("relative date at %s = %q, want %q", tc.offset, got, tc.want)
		}
	}
}
