package handlers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/evaluator"
)

func TestPolicyPackSummariesAreSortedForSettings(t *testing.T) {
	t.Parallel()

	registry, err := evaluator.LoadBuiltin()
	if err != nil {
		t.Fatalf("LoadBuiltin() error = %v", err)
	}

	summaries := policyPackSummaries(registry)
	if len(summaries) != registry.PackCount() {
		t.Fatalf("summaries len = %d, want %d", len(summaries), registry.PackCount())
	}

	for i := 1; i < len(summaries); i++ {
		previous := summaries[i-1]
		current := summaries[i]
		if previous.Domain > current.Domain || previous.Domain == current.Domain && previous.ID > current.ID {
			t.Fatalf("summaries not sorted at %d: %+v before %+v", i, previous, current)
		}
	}

	foundCredential := false
	for _, summary := range summaries {
		if summary.Domain == "credential" && summary.ID == "builtin.credential.risk" && summary.Version != "" {
			foundCredential = true
		}
	}
	if !foundCredential {
		t.Fatalf("summaries missing built-in credential policy: %+v", summaries)
	}
}

func TestHandleResyncStreamEmitsInnerStatusAndDone(t *testing.T) {
	c, rec := newTestContext(http.MethodGet, "http://example.com/settings/resync/stream")
	h := &Handlers{}

	if err := h.HandleResyncStream(c); err != nil {
		t.Fatalf("HandleResyncStream() error = %v", err)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
	}
	body := rec.Body.String()
	assertContains(t, body, "event: status")
	assertContains(t, body, "event: done")
	if strings.Contains(body, "Sync complete") {
		t.Fatalf("stream reported success without a finished manual sync: %s", body)
	}
	if strings.Contains(body, "sse-connect") || strings.Contains(body, `id="settings-sync-status"`) {
		t.Fatalf("SSE payload included reconnect wrapper: %s", body)
	}
}

func TestHandleResyncStreamEmitsFailureForFailedManualJob(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		if _, err := pool.Exec(ctx, `
			INSERT INTO sync_jobs (id, lane, trigger_kind, status, attempt_count, available_at, finished_at, last_error)
			VALUES ('00000000-0000-0000-0000-000000000001', 'full', 'manual', 'failed', 1, now(), now(), 'boom')
		`); err != nil {
			t.Fatalf("insert failed sync job: %v", err)
		}

		c, rec := newTestContext(http.MethodGet, "http://example.com/settings/resync/stream")
		if err := h.HandleResyncStream(c); err != nil {
			t.Fatalf("HandleResyncStream() error = %v", err)
		}

		body := rec.Body.String()
		assertContains(t, body, "event: status")
		assertContains(t, body, "event: done")
		assertContains(t, body, "Sync failed")
		if strings.Contains(body, "Sync complete") {
			t.Fatalf("failed stream reported success: %s", body)
		}
	})
}

func TestHandleResyncStatusTriggersFailureForFailedManualJob(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		if _, err := pool.Exec(ctx, `
			INSERT INTO sync_jobs (id, lane, trigger_kind, status, attempt_count, available_at, finished_at, last_error)
			VALUES ('00000000-0000-0000-0000-000000000002', 'full', 'manual', 'failed', 1, now(), now(), 'boom')
		`); err != nil {
			t.Fatalf("insert failed sync job: %v", err)
		}

		c, rec := newTestContext(http.MethodGet, "http://example.com/settings/resync/status")
		c.Request().Header.Set("HX-Request", "true")
		if err := h.HandleResyncStatus(c); err != nil {
			t.Fatalf("HandleResyncStatus() error = %v", err)
		}

		body := rec.Body.String()
		assertContains(t, body, "Sync failed")
		trigger := rec.Header().Get("HX-Trigger")
		assertContains(t, trigger, "osspm:data-sync-changed")
		assertContains(t, trigger, `"status":"error"`)
	})
}

func TestConnectorErrorMessageHidesServerConfigNames(t *testing.T) {
	t.Parallel()

	got := connectorErrorMessage(fmt.Errorf("%w: set CONNECTOR_SECRET_KEY or CONNECTOR_SECRET_KEY_FILE", configstore.ErrConnectorSecretKeyRequired))
	if strings.Contains(got, "CONNECTOR_SECRET_KEY") {
		t.Fatalf("message leaked environment variable name: %q", got)
	}

	if got := connectorErrorMessage(errors.New("github token is required")); got != "GitHub token is required." {
		t.Fatalf("connectorErrorMessage() = %q, want %q", got, "GitHub token is required.")
	}
	if got := connectorErrorMessage(errors.New("aws identity center region is required")); got != "AWS Identity Center region is required." {
		t.Fatalf("connectorErrorMessage() = %q, want %q", got, "AWS Identity Center region is required.")
	}
	if got := connectorErrorMessage(errors.New("vault approle mount path is required.")); got != "Vault AppRole mount path is required." {
		t.Fatalf("connectorErrorMessage() = %q, want %q", got, "Vault AppRole mount path is required.")
	}
	if got := connectorErrorMessage(errors.New("vault ca certificate PEM is invalid")); got != "Vault CA certificate PEM is invalid." {
		t.Fatalf("connectorErrorMessage() = %q, want %q", got, "Vault CA certificate PEM is invalid.")
	}
	if got := connectorErrorMessage(errors.New("okta eventbridge secret is required")); got != "Okta EventBridge secret is required." {
		t.Fatalf("connectorErrorMessage() = %q, want %q", got, "Okta EventBridge secret is required.")
	}
}

func TestManualSyncTerminalStatusFromRowHandlesNoRows(t *testing.T) {
	t.Parallel()

	status, label, err := manualSyncTerminalStatusFromRow("", pgx.ErrNoRows)
	if err != nil {
		t.Fatalf("manualSyncTerminalStatusFromRow(pgx.ErrNoRows) error = %v", err)
	}
	if status != "" || label != "" {
		t.Fatalf("manualSyncTerminalStatusFromRow(pgx.ErrNoRows) = (%q, %q), want empty", status, label)
	}

	status, label, err = manualSyncTerminalStatusFromRow("failed", nil)
	if err != nil || status != "error" || label != "Sync failed" {
		t.Fatalf("manualSyncTerminalStatusFromRow(failed) = (%q, %q, %v), want (error, Sync failed, nil)", status, label, err)
	}

	status, label, err = manualSyncTerminalStatusFromRow("succeeded", nil)
	if err != nil || status != "success" || label != "Sync complete" {
		t.Fatalf("manualSyncTerminalStatusFromRow(succeeded) = (%q, %q, %v), want (success, Sync complete, nil)", status, label, err)
	}

	boom := errors.New("db down")
	if _, _, err := manualSyncTerminalStatusFromRow("", boom); !errors.Is(err, boom) {
		t.Fatalf("manualSyncTerminalStatusFromRow(error) = %v, want %v", err, boom)
	}
}
