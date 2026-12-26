package handlers

import (
	"bytes"
	"context"
	"errors"
	"log"
	"log/slog"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

type backlinkDB struct {
	gen.DBTX
	calls    int
	cancelAt int
	cancel   context.CancelFunc
	errs     [2]error
}

func (db *backlinkDB) QueryRow(context.Context, string, ...any) pgx.Row {
	db.calls++
	if db.calls == db.cancelAt {
		db.cancel()
	}
	return db
}

func (db *backlinkDB) Scan(dest ...any) error {
	if err := db.errs[db.calls-1]; err != nil {
		return err
	}
	*dest[1].(*int64) = 42 // IdentityID from the link-only fallback.
	return nil
}

func TestIdentityBacklinkForAccountErrors(t *testing.T) {
	failed := errors.New("lookup failed")
	for _, tt := range []struct {
		name                    string
		cancelAt                int
		lookupErr, fallbackErr  error
		wantCalls, wantWarnings int
		wantHref                string
	}{
		{"canceled during lookup", 1, failed, failed, 1, 0, ""},
		{"canceled during fallback", 2, failed, failed, 2, 1, ""},
		{"both failed", 0, failed, failed, 2, 2, ""},
		{"fallback succeeded", 0, failed, nil, 2, 1, "/identities/42"},
		{"no link", 0, pgx.ErrNoRows, nil, 1, 0, ""},
		{"no link on fallback", 0, failed, pgx.ErrNoRows, 2, 1, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			db := &backlinkDB{cancelAt: tt.cancelAt, cancel: cancel, errs: [2]error{tt.lookupErr, tt.fallbackErr}}
			h := &Handlers{Q: gen.New(db)}

			var logs bytes.Buffer
			defer log.SetFlags(log.Flags())
			defer log.SetOutput(log.Writer())
			defer slog.SetDefault(slog.Default())
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))

			href, name := h.identityBacklinkForAccount(ctx, 7)
			warnings := bytes.Count(logs.Bytes(), []byte("level=WARN"))
			t.Logf("QueryRow calls = %d, warnings = %d, backlink = (%q, %q)", db.calls, warnings, href, name)
			if db.calls != tt.wantCalls || warnings != tt.wantWarnings || href != tt.wantHref || name != "" {
				t.Errorf("want %d calls, %d warnings and backlink (%q, %q)", tt.wantCalls, tt.wantWarnings, tt.wantHref, "")
			}
		})
	}
}

func TestOktaGroupBadgesFromEntitlementsUsesGenericMemberships(t *testing.T) {
	t.Parallel()

	entitlements := []gen.ListEntitlementsForAccountIDsRow{
		{
			Kind:     "group_membership",
			Resource: "group:00g-eng",
			RawJson:  []byte(`{"attributes":{"target":{"external_id":"00g-eng","display_name":"Engineering"}}}`),
		},
		{
			Kind:     "application_assignment",
			Resource: "0oa-payroll",
		},
		{
			Kind:     "group_membership",
			Resource: "group:00g-it",
		},
	}

	badges, names := oktaGroupBadgesFromEntitlements(entitlements)
	if len(badges) != 2 {
		t.Fatalf("badges len = %d, want 2: %+v", len(badges), badges)
	}
	if badges[0].Name != "00g-it" || badges[0].ExternalID != "00g-it" {
		t.Fatalf("first badge = %+v, want 00g-it/00g-it", badges[0])
	}
	if badges[1].Name != "Engineering" || badges[1].ExternalID != "00g-eng" {
		t.Fatalf("second badge = %+v, want Engineering/00g-eng", badges[1])
	}
	if names["00g-eng"] != "Engineering" || names["00g-it"] != "00g-it" {
		t.Fatalf("names = %+v, want generic group membership names", names)
	}
}
