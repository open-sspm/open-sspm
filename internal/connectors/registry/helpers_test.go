package registry

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

type fakeDB struct {
	execErr error
}

func (f fakeDB) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, f.execErr
}
func (f fakeDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	panic("unexpected Query call")
}
func (f fakeDB) QueryRow(context.Context, string, ...any) pgx.Row {
	panic("unexpected QueryRow call")
}

func TestFailSyncRun(t *testing.T) {
	t.Parallel()

	runErr := errors.New("sync failed")
	tests := []struct {
		name       string
		q          *gen.Queries
		wantJoined bool
	}{
		{"returns original error when persisted", gen.New(fakeDB{}), false},
		{"joins persist error", gen.New(fakeDB{execErr: errors.New("db unavailable")}), true},
		{"joins error when queries nil", nil, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := FailSyncRun(context.Background(), tc.q, 42, runErr, SyncErrorKindAPI)
			if !errors.Is(err, runErr) {
				t.Fatalf("expected error %v to wrap %v", err, runErr)
			}
			if tc.wantJoined && err.Error() == runErr.Error() {
				t.Fatalf("expected joined persistence failure details in %q", err.Error())
			}
			if !tc.wantJoined && err.Error() != runErr.Error() {
				t.Fatalf("expected original error %q, got %q", runErr.Error(), err.Error())
			}
		})
	}
}

type stubDefKind struct {
	kind string
}

func (d stubDefKind) Kind() string                            { return d.kind }
func (d stubDefKind) DisplayName() string                     { return d.kind }
func (d stubDefKind) Role() IntegrationRole                   { return RoleApp }
func (d stubDefKind) DecodeConfig([]byte) (any, error)        { return nil, nil }
func (d stubDefKind) ValidateConfig(any) error                { return nil }
func (d stubDefKind) IsConfigured(any) bool                   { return true }
func (d stubDefKind) SourceName(any) string                   { return "" }
func (d stubDefKind) MetricsProvider() MetricsProvider        { return nil }
func (d stubDefKind) NewIntegration(any) (Integration, error) { return nil, nil }

func TestConfiguredSourcePairsFiltersEnabledConfiguredAndNormalizesAWS(t *testing.T) {
	t.Parallel()

	states := []ConnectorState{
		{Definition: stubDefKind{kind: configstore.KindAWSIdentityCenter}, Enabled: true, Configured: true, SourceName: "prod"},
		{Definition: stubDefKind{kind: configstore.KindAWSIdentityCenter}, Enabled: true, Configured: true, SourceName: "prod"},
		{Definition: stubDefKind{kind: configstore.KindOkta}, Enabled: true, Configured: true, SourceName: "acme.okta.com"},
		{Definition: stubDefKind{kind: configstore.KindGitHub}, Enabled: false, Configured: true, SourceName: "disabled-org"},
		{Definition: stubDefKind{kind: configstore.KindDatadog}, Enabled: true, Configured: false, SourceName: "unconfigured"},
		{Definition: nil, Enabled: true, Configured: true, SourceName: "nil-def"},
	}

	kinds, names := ConfiguredSourcePairs(states)
	wantKinds := []string{"aws", "okta"}
	wantNames := []string{"prod", "acme.okta.com"}
	if !slices.Equal(kinds, wantKinds) || !slices.Equal(names, wantNames) {
		t.Fatalf("ConfiguredSourcePairs() = (%v, %v), want (%v, %v)", kinds, names, wantKinds, wantNames)
	}
}
