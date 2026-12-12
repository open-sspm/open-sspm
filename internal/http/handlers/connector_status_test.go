package handlers

import (
	"testing"
	"time"
)

func TestStaleAfterInterval(t *testing.T) {
	cases := []struct {
		name string
		in   time.Duration
		want time.Duration
	}{
		{name: "zero", in: 0, want: 2 * time.Hour},
		{name: "15m", in: 15 * time.Minute, want: 2 * time.Hour},
		{name: "30m", in: 30 * time.Minute, want: 2 * time.Hour},
		{name: "1h", in: time.Hour, want: 4 * time.Hour},
		{name: "24h", in: 24 * time.Hour, want: 72 * time.Hour},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := staleAfterInterval(tc.in); got != tc.want {
				t.Fatalf("staleAfterInterval(%s)=%s want %s", tc.in, got, tc.want)
			}
		})
	}
}

func TestConnectorHealthFromRollup(t *testing.T) {
	now := time.Date(2026, 1, 16, 12, 0, 0, 0, time.UTC)
	threeDaysAgo := now.Add(-72 * time.Hour)
	threeHoursAgo := now.Add(-3 * time.Hour)
	oneHourAgo := now.Add(-time.Hour)

	cases := []struct {
		name string
		in   syncRunRollup
		want connectorHealthStatus
	}{
		{name: "no success", in: syncRunRollup{lastRunStatus: "error"}, want: connectorHealthNeverSynced},
		{
			name: "stale success",
			in: syncRunRollup{
				lastRunStatus:     "error",
				lastSuccessAt:     &threeHoursAgo,
				lastRunFinishedAt: &threeHoursAgo,
			},
			want: connectorHealthStale,
		},
		{
			name: "degraded but fresh",
			in: syncRunRollup{
				lastRunStatus:     "error",
				lastSuccessAt:     &oneHourAgo,
				lastRunFinishedAt: &oneHourAgo,
			},
			want: connectorHealthDegraded,
		},
		{
			name: "healthy",
			in: syncRunRollup{
				lastRunStatus:     "success",
				lastSuccessAt:     &oneHourAgo,
				lastRunFinishedAt: &oneHourAgo,
			},
			want: connectorHealthHealthy,
		},
		{
			name: "stuck running outranks recent success",
			in: syncRunRollup{
				lastRunStatus:          "success",
				lastSuccessAt:          &oneHourAgo,
				lastRunFinishedAt:      &oneHourAgo,
				runningCount:           1,
				oldestRunningStartedAt: &threeDaysAgo,
			},
			want: connectorHealthStuck,
		},
		{
			name: "recent running does not mark connector stuck",
			in: syncRunRollup{
				lastRunStatus:          "success",
				lastSuccessAt:          &oneHourAgo,
				lastRunFinishedAt:      &oneHourAgo,
				runningCount:           1,
				oldestRunningStartedAt: &oneHourAgo,
			},
			want: connectorHealthHealthy,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := connectorHealthFromRollup(now, 15*time.Minute, tc.in)
			if got != tc.want {
				t.Fatalf("connectorHealthFromRollup=%q want %q", got, tc.want)
			}
		})
	}
}

func TestConnectorHealthWrapper(t *testing.T) {
	now := time.Date(2026, 1, 16, 12, 0, 0, 0, time.UTC)
	oneHourAgo := now.Add(-time.Hour)
	threeDaysAgo := now.Add(-72 * time.Hour)

	cases := []struct {
		name              string
		in                connectorHealthInput
		wantStatus        connectorHealthStatus
		wantEnabled       bool
		wantAttention     bool
		wantLastSuccess   string
		wantLastRun       string
		checkStatusLabels bool
	}{
		{
			name:              "unsupported",
			in:                connectorHealthInput{syncable: false, configured: true, enabled: true, now: now},
			wantStatus:        connectorHealthUnsupported,
			checkStatusLabels: true,
		},
		{
			name:       "not configured",
			in:         connectorHealthInput{syncable: true, configured: false, enabled: true, now: now},
			wantStatus: connectorHealthNotConfigured,
		},
		{
			name: "disabled",
			in: connectorHealthInput{
				syncable: true, configured: true, enabled: false, now: now,
				rollup: syncRunRollup{lastSuccessAt: &oneHourAgo, lastRunStatus: "success", lastRunFinishedAt: &oneHourAgo},
			},
			wantStatus:  connectorHealthDisabled,
			wantEnabled: false,
		},
		{
			name: "never synced needs attention",
			in: connectorHealthInput{
				syncable: true, configured: true, enabled: true, expectedInterval: 15 * time.Minute, now: now,
			},
			wantStatus:      connectorHealthNeverSynced,
			wantEnabled:     true,
			wantAttention:   true,
			wantLastSuccess: "—",
		},
		{
			name: "stuck running needs attention and surfaces count",
			in: connectorHealthInput{
				syncable: true, configured: true, enabled: true, expectedInterval: 15 * time.Minute, now: now,
				rollup: syncRunRollup{
					lastSuccessAt: &oneHourAgo, lastRunStatus: "success", lastRunFinishedAt: &oneHourAgo,
					runningCount: 2, oldestRunningStartedAt: &threeDaysAgo,
				},
			},
			wantStatus:    connectorHealthStuck,
			wantEnabled:   true,
			wantAttention: true,
			wantLastRun:   "Success · 1h ago · 2 running, oldest 3d ago",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := connectorHealth(tc.in)
			if got.status != tc.wantStatus {
				t.Fatalf("status=%q want %q", got.status, tc.wantStatus)
			}
			if got.countsAsEnabled != tc.wantEnabled {
				t.Fatalf("countsAsEnabled=%v want %v", got.countsAsEnabled, tc.wantEnabled)
			}
			if got.needsAttention != tc.wantAttention {
				t.Fatalf("needsAttention=%v want %v", got.needsAttention, tc.wantAttention)
			}
			if tc.checkStatusLabels && (got.statusLabel == "" || got.statusClass == "") {
				t.Fatalf("missing statusLabel/statusClass: %+v", got)
			}
			if tc.wantLastSuccess != "" && got.lastSuccessLabel != tc.wantLastSuccess {
				t.Fatalf("lastSuccessLabel=%q want %q", got.lastSuccessLabel, tc.wantLastSuccess)
			}
			if tc.wantLastRun != "" && got.lastRunLabel != tc.wantLastRun {
				t.Fatalf("lastRunLabel=%q want %q", got.lastRunLabel, tc.wantLastRun)
			}
		})
	}
}
