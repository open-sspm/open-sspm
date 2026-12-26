package github

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/open-sspm/open-sspm/internal/connectors/registry"
)

func TestBuildGitHubPATRequestCredentialRows(t *testing.T) {
	t.Parallel()

	rows := buildGitHubPATRequestCredentialRows("acme", []PersonalAccessTokenRequest{
		{
			ID:                  701,
			TokenID:             9001,
			TokenName:           "prod automation",
			Status:              "pending_review",
			OwnerLogin:          "octo-bot",
			OwnerID:             41,
			RepositorySelection: "all",
			Permissions:         map[string]string{"contents": "write"},
			CreatedAtRaw:        "2026-01-07T00:00:00Z",
			ExpiresAtRaw:        "2026-04-01T00:00:00Z",
			ReviewerLogin:       "security-admin",
			ReviewerID:          51,
		},
	})
	if len(rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(rows))
	}

	row := rows[0]
	if row.CredentialKind != "github_pat_request" {
		t.Fatalf("credential kind=%q, want github_pat_request", row.CredentialKind)
	}
	if row.Status != "pending_approval" {
		t.Fatalf("status=%q, want pending_approval", row.Status)
	}
	if row.CreatedByKind != "github_user" || row.CreatedByExternalID != "octo-bot" {
		t.Fatalf("unexpected creator attribution: kind=%q external_id=%q", row.CreatedByKind, row.CreatedByExternalID)
	}
	if row.ApprovedByKind != "github_user" || row.ApprovedByExternalID != "security-admin" {
		t.Fatalf("unexpected approver attribution: kind=%q external_id=%q", row.ApprovedByKind, row.ApprovedByExternalID)
	}

	var scope map[string]any
	if err := json.Unmarshal(row.ScopeJSON, &scope); err != nil {
		t.Fatalf("scope json unmarshal: %v", err)
	}
	if got, _ := scope["organization"].(string); got != "acme" {
		t.Fatalf("scope organization=%v, want acme", scope["organization"])
	}
}

func TestBuildGitHubPATCredentialRowsStatus(t *testing.T) {
	t.Parallel()

	rows := buildGitHubPATCredentialRows("acme", []PersonalAccessToken{
		{
			ID:           9001,
			Name:         "prod automation",
			OwnerLogin:   "octo-bot",
			ExpiresAtRaw: "2020-01-01T00:00:00Z",
		},
		{
			ID:         9002,
			Name:       "revoked token",
			OwnerLogin: "octo-bot",
			Revoked:    true,
		},
		{
			ID:         9003,
			Name:       "active but revoked",
			Status:     "active",
			OwnerLogin: "octo-bot",
			Revoked:    true,
		},
		{
			ID:         9004,
			Name:       "approved but expired flag",
			Status:     "approved",
			OwnerLogin: "octo-bot",
			Expired:    true,
		},
		{
			ID:           9005,
			Name:         "granted but past expiry",
			Status:       "granted",
			OwnerLogin:   "octo-bot",
			ExpiresAtRaw: "2020-01-01T00:00:00Z",
		},
		{
			ID:           9006,
			Name:         "active future token",
			Status:       "active",
			OwnerLogin:   "octo-bot",
			ExpiresAtRaw: "2099-01-01T00:00:00Z",
		},
	})
	wantStatuses := []string{"expired", "revoked", "revoked", "expired", "expired", "active"}
	if len(rows) != len(wantStatuses) {
		t.Fatalf("expected %d rows, got %d", len(wantStatuses), len(rows))
	}
	for i, want := range wantStatuses {
		if rows[i].Status != want {
			t.Fatalf("row[%d] status=%q, want %q", i, rows[i].Status, want)
		}
	}
}

func TestBuildGitHubAuditEventRowsPATRequest(t *testing.T) {
	t.Parallel()

	rows := buildGitHubAuditEventRows("acme", []AuditLogEvent{
		{
			DocumentID:   "doc-701",
			Action:       "org.personal_access_token_request.approve",
			Actor:        "security-admin",
			CreatedAtRaw: "2026-01-07T00:00:00Z",
			RequestID:    "701",
		},
	})
	if len(rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(rows))
	}

	row := rows[0]
	if row.CredentialKind != "github_pat_request" {
		t.Fatalf("credential kind=%q, want github_pat_request", row.CredentialKind)
	}
	if row.CredentialExternalID != "701" {
		t.Fatalf("credential external id=%q, want 701", row.CredentialExternalID)
	}
	if row.TargetKind != "organization" || row.TargetExternalID != "acme" {
		t.Fatalf("unexpected target: kind=%q external_id=%q", row.TargetKind, row.TargetExternalID)
	}
}

func TestSyncProgrammaticAccessFailsWhenDatasetUnavailable(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/orgs/acme/repos":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[]`))
		case "/orgs/acme/personal-access-token-requests":
			http.Error(w, `{"message":"forbidden"}`, http.StatusForbidden)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	client, err := New(srv.URL, "token")
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	integration := NewGitHubIntegration(client, "acme", "", 1, false)
	_, err = integration.syncProgrammaticAccess(context.Background(), nil, func(registry.Event) {}, 42)
	if err == nil {
		t.Fatalf("syncProgrammaticAccess() error = nil, want non-nil")
	}
	if !errors.Is(err, ErrDatasetUnavailable) {
		t.Fatalf("syncProgrammaticAccess() error = %v, want wrapped ErrDatasetUnavailable", err)
	}

	var syncErr *programmaticSyncError
	if !errors.As(err, &syncErr) {
		t.Fatalf("syncProgrammaticAccess() error = %T, want *programmaticSyncError", err)
	}
	if syncErr.kind != registry.SyncErrorKindAPI {
		t.Fatalf("syncProgrammaticAccess() error kind = %q, want %q", syncErr.kind, registry.SyncErrorKindAPI)
	}
}

func TestResolveGitHubMemberEmailFallsThroughEmptySCIMEmail(t *testing.T) {
	t.Parallel()

	external := map[string]githubExternalIdentity{
		"alice": {
			scimUserName: "alice-scim",
			scimEmail:    "alice.scim@example.com",
			userEmail:    "alice.gh@example.com",
		},
		"bob": {
			nameID: "bob@example.com",
		},
	}
	scimByLogin := map[string]SCIMUser{
		// Matched by login, but has no email and non-email username -> PreferredEmail() is "".
		"alice": {UserName: "alice-non-email", GitHubLogin: "alice"},
		"bob":   {UserName: "bob-non-email", GitHubLogin: "bob"},
	}
	scimByUserName := map[string]SCIMUser{
		"alice-scim": {UserName: "alice-scim", Emails: []SCIMEmail{{Value: "alice.from.username@example.com", Primary: true}}},
	}

	if got := resolveGitHubMemberEmail("alice", true, external, scimByLogin, scimByUserName); got != "alice.from.username@example.com" {
		t.Fatalf("resolveGitHubMemberEmail(alice) = %q, want fallthrough to scimByUserName email", got)
	}
	if got := resolveGitHubMemberEmail("bob", true, external, scimByLogin, scimByUserName); got != "bob@example.com" {
		t.Fatalf("resolveGitHubMemberEmail(bob) = %q, want fallthrough to SAML nameID email", got)
	}
}
