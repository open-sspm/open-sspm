package registry

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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
