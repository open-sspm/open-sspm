package sync

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

type orchestratorRetryIntegration struct {
	kind  string
	name  string
	role  registry.IntegrationRole
	errs  []error
	calls int
}

func (i *orchestratorRetryIntegration) Kind() string { return i.kind }
func (i *orchestratorRetryIntegration) Name() string { return i.name }
func (i *orchestratorRetryIntegration) Role() registry.IntegrationRole {
	return i.role
}
func (i *orchestratorRetryIntegration) InitEvents() []registry.Event { return nil }
func (i *orchestratorRetryIntegration) Run(context.Context, *gen.Queries, *pgxpool.Pool, func(registry.Event), registry.RunMode) error {
	idx := i.calls
	i.calls++
	if idx < len(i.errs) {
		return i.errs[idx]
	}
	return nil
}

type orchestratorTimeoutErr struct{}

func (orchestratorTimeoutErr) Error() string { return "timeout" }
func (orchestratorTimeoutErr) Timeout() bool { return true }

func TestOrchestrator_TimeoutRetry(t *testing.T) {
	t.Parallel()

	boom := errors.New("boom")
	cases := []struct {
		name      string
		errs      []error
		wantErr   error
		wantCalls int
	}{
		{
			name:      "retries timeout failure and succeeds",
			errs:      []error{context.DeadlineExceeded, nil},
			wantCalls: 2,
		},
		{
			name:      "does not retry non-timeout failure",
			errs:      []error{boom},
			wantErr:   boom,
			wantCalls: 1,
		},
		{
			name:      "honors max retry attempts on repeated timeouts",
			errs:      []error{context.DeadlineExceeded, context.DeadlineExceeded},
			wantErr:   context.DeadlineExceeded,
			wantCalls: 2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			orch := NewOrchestrator(&pgxpool.Pool{}, nil)
			orch.SetLockManager(orchestratorTestLockManager{})
			orch.SetRunMode(registry.RunModeDiscovery)
			orch.timeoutRetryAttempts = 2
			orch.timeoutRetryDelay = 0

			integration := &orchestratorRetryIntegration{
				kind: "okta",
				name: "example.okta.com",
				role: registry.RoleIdP,
				errs: tc.errs,
			}
			if err := orch.AddIntegration(integration); err != nil {
				t.Fatalf("AddIntegration() error = %v", err)
			}

			err := orch.RunOnce(context.Background())
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("RunOnce() error = %v, want nil", err)
				}
			} else if !errors.Is(err, tc.wantErr) {
				t.Fatalf("RunOnce() error = %v, want %v", err, tc.wantErr)
			}
			if integration.calls != tc.wantCalls {
				t.Fatalf("calls = %d, want %d", integration.calls, tc.wantCalls)
			}
		})
	}
}

func TestIsRetryableTimeoutError(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		err  error
		want bool
	}{
		{name: "deadline exceeded", err: context.DeadlineExceeded, want: true},
		{name: "timeout interface", err: orchestratorTimeoutErr{}, want: true},
		{name: "context canceled", err: context.Canceled, want: false},
		{name: "generic error", err: errors.New("boom"), want: false},
		{
			name: "lock lost wrapping timeout",
			err: errors.Join(
				errors.New("integration failed"),
				fmt.Errorf("%w: %w", errSyncLockLost, context.DeadlineExceeded),
			),
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := isRetryableTimeoutError(tc.err); got != tc.want {
				t.Fatalf("isRetryableTimeoutError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}
