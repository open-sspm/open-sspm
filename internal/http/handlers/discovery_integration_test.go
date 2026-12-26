package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v5"
	"github.com/open-sspm/open-sspm/internal/auth"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/http/authn"
	"github.com/open-sspm/open-sspm/internal/readmodels"
	"golang.org/x/sync/errgroup"
)

func TestHandleDiscoveryAppsFiltersManagedState(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{
			DiscoveryEnabled: true,
			Domain:           "acme.okta.com",
			Token:            "token-1",
		})
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindGitHub, true, configstore.GitHubConfig{
			Org:   "acme",
			Token: "github-token",
		})

		oktaRunID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindOkta, "acme.okta.com")
		_ = insertCommandSearchSyncRun(t, ctx, pool, configstore.KindGitHub, "acme")

		managedAppID := insertCommandSearchDiscoveryApp(
			t,
			ctx,
			pool,
			q,
			oktaRunID,
			configstore.KindOkta,
			"acme.okta.com",
			"managed-gh-app",
			"Managed GitHub App",
			"github.com",
			"GitHub",
			"managed-gh-app",
		)
		upsertDiscoveryPrimaryBinding(t, ctx, q, managedAppID, configstore.KindGitHub, "acme")

		_ = insertCommandSearchDiscoveryApp(
			t,
			ctx,
			pool,
			q,
			oktaRunID,
			configstore.KindOkta,
			"acme.okta.com",
			"unmanaged-no-binding",
			"Unmanaged No Binding",
			"example.com",
			"Example",
			"unmanaged-no-binding",
		)

		body := renderDiscoveryApps(t, h, "http://example.com/discovery/apps?managed_state=managed")
		assertContains(t, body, "Managed GitHub App")
		assertNotContains(t, body, "Unmanaged No Binding")
	})
}

func TestHandleDiscoveryAppsHTMXReturnsResultsShellOnly(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{
			DiscoveryEnabled: true,
			Domain:           "acme.okta.com",
			Token:            "token-1",
		})

		oktaRunID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindOkta, "acme.okta.com")
		insertCommandSearchDiscoveryApp(
			t,
			ctx,
			pool,
			q,
			oktaRunID,
			configstore.KindOkta,
			"acme.okta.com",
			"managed-gh-app",
			"Managed GitHub App",
			"github.com",
			"GitHub",
			"managed-gh-app",
		)

		c, rec := newTestContext(http.MethodGet, "http://example.com/discovery/apps")
		(*c).Request().Header.Set("HX-Request", "true")
		(*c).Request().Header.Set("HX-Target", "discovery-apps-results")

		if err := h.HandleDiscoveryApps(c); err != nil {
			t.Fatalf("HandleDiscoveryApps(): %v", err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}

		body := rec.Body.String()
		assertContains(t, body, `id="discovery-apps-results"`)
		assertContains(t, body, "1 result")
		assertContains(t, body, "All configured discovery sources")
		assertNotContains(t, body, `data-osspm-askbar`)
		assertNotContains(t, body, `data-enter-only-query="q"`)
		assertContains(t, body, `aria-label="View details for Managed GitHub App"`)
		assertNotContains(t, body, "<!doctype html>")
	})
}

func TestHandleDiscoveryAppGovernanceUpdatePersistsDecisionHistory(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindGitHub, true, configstore.GitHubConfig{
			Org:   "acme",
			Token: "github-token",
		})

		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{
			Domain: "acme.okta.com", Token: "demo", DiscoveryEnabled: true,
		})
		_ = insertCommandSearchSyncRun(t, ctx, pool, configstore.KindGitHub, "acme")
		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindOkta, "acme.okta.com")
		currentID := insertCommandSearchDiscoveryApp(t, ctx, pool, q, runID, configstore.KindOkta, "acme.okta.com", "shadow-app", "Shadow App", "shadow.example.com", "Example", "shadow-app")
		replacementID := insertCommandSearchDiscoveryApp(t, ctx, pool, q, runID, configstore.KindOkta, "acme.okta.com", "approved-app", "Approved App", "approved.example.com", "Example", "approved-app")
		upsertDiscoveryPrimaryBinding(t, ctx, q, replacementID, configstore.KindGitHub, "acme")

		adminUserID := insertDiscoveryAuthUser(t, ctx, pool, "admin@example.com", "admin")
		insertCommandSearchIdentity(t, ctx, pool, "human", "owner@example.com", "Owner User")
		insertCommandSearchIdentity(t, ctx, pool, "human", "reviewer@example.com", "Reviewer User")

		dueDate := time.Now().UTC().AddDate(0, 0, 15).Format("2006-01-02")
		form := url.Values{
			"owner_email":             []string{"owner@example.com"},
			"review_owner_email":      []string{"reviewer@example.com"},
			"review_disposition":      []string{"replace"},
			"follow_up_due_date":      []string{dueDate},
			"ticket_ref":              []string{"SEC-123"},
			"notes":                   []string{"Needs migration"},
			"replacement_saas_app_id": []string{strconv.FormatInt(replacementID, 10)},
		}
		submit := func(values url.Values) {
			t.Helper()
			c, rec := newFormTestContext(http.MethodPost, "http://example.com/discovery/apps/"+strconv.FormatInt(currentID, 10)+"/governance", values)
			(*c).SetPath("/discovery/apps/:id/governance")
			(*c).SetPathValues(echo.PathValues{{Name: "id", Value: strconv.FormatInt(currentID, 10)}})
			(*c).Set(authn.ContextKeyPrincipal, auth.Principal{UserID: adminUserID, Email: "admin@example.com", Role: "admin"})

			if err := h.HandleDiscoveryAppGovernanceUpdate(c); err != nil {
				t.Fatalf("HandleDiscoveryAppGovernanceUpdate(): %v", err)
			}
			if rec.Code != http.StatusSeeOther {
				t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusSeeOther, rec.Body.String())
			}
		}

		submit(form)
		// A browser retry or duplicate non-HTMX POST must not append the same
		// audit decision a second time.
		submit(form)

		row := getDiscoveryAppByIDForTest(t, ctx, q, h, currentID)
		if row.ReviewDisposition != "replace" {
			t.Fatalf("review disposition = %q, want replace", row.ReviewDisposition)
		}
		if row.OwnerPrimaryEmail != "owner@example.com" {
			t.Fatalf("owner email = %q, want owner@example.com", row.OwnerPrimaryEmail)
		}
		if row.ReviewOwnerPrimaryEmail != "reviewer@example.com" {
			t.Fatalf("review owner email = %q, want reviewer@example.com", row.ReviewOwnerPrimaryEmail)
		}
		if !row.FollowUpDueDate.Valid || row.FollowUpDueDate.Time.UTC().Format("2006-01-02") != dueDate {
			t.Fatalf("follow-up date = %+v, want %s", row.FollowUpDueDate, dueDate)
		}
		if row.TicketRef != "SEC-123" || row.Notes != "Needs migration" {
			t.Fatalf("ticket/notes = %q/%q, want SEC-123/Needs migration", row.TicketRef, row.Notes)
		}
		if row.ReplacementSaasAppID != replacementID || row.ReplacementDisplayName != "Approved App" {
			t.Fatalf("replacement = %d/%q, want %d/Approved App", row.ReplacementSaasAppID, row.ReplacementDisplayName, replacementID)
		}

		history := discoveryDecisionHistory(t, ctx, q, currentID)
		if len(history) != 1 {
			t.Fatalf("history len = %d, want 1", len(history))
		}
		if history[0].ChangedByAuthUserEmail != "admin@example.com" || history[0].ReviewDisposition != "replace" {
			t.Fatalf("history row = %+v", history[0])
		}

		changedForm := url.Values{}
		for key, values := range form {
			changedForm[key] = append([]string(nil), values...)
		}
		changedForm.Set("notes", "Migration approved")
		submit(changedForm)
		history = discoveryDecisionHistory(t, ctx, q, currentID)
		if len(history) != 2 || history[0].Notes != "Migration approved" {
			t.Fatalf("changed history = %+v, want a second decision", history)
		}

		cleared := url.Values{"review_disposition": {"under_review"}}
		submit(cleared)
		submit(cleared)
		row = getDiscoveryAppByIDForTest(t, ctx, q, h, currentID)
		if row.OwnerIdentityID != 0 || row.ReviewOwnerIdentityID != 0 || row.FollowUpDueDate.Valid || row.ReplacementSaasAppID != 0 {
			t.Fatal("governance retained cleared fields")
		}
		history = discoveryDecisionHistory(t, ctx, q, currentID)
		if len(history) != 3 || history[0].OwnerPrimaryEmail != "" || history[0].ReviewOwnerPrimaryEmail != "" ||
			history[0].FollowUpDueDate.Valid || history[0].ReplacementSaasAppID != 0 {
			t.Fatalf("want one decision with cleared fields, got %+v", history)
		}
	})
}

func TestPersistDiscoveryGovernanceUpdateSerializesDecisionsAndRollsBackOnRefreshError(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindEntra, "tenant-1")
		appID := insertCommandSearchDiscoveryApp(t, ctx, pool, q, runID, configstore.KindEntra, "tenant-1", "shadow-app", "Shadow App", "shadow.example.com", "Example", "shadow-app")
		first := insertDiscoveryAuthUser(t, ctx, pool, "first@example.com", "admin")
		second := insertDiscoveryAuthUser(t, ctx, pool, "second@example.com", "admin")
		save := func(actor int64, notes string) error {
			form := discoveryGovernanceFormInput{reviewDispositionInput: "under_review", notesInput: notes}
			return h.persistDiscoveryGovernanceUpdate(ctx, appID, form, discoveryGovernanceIdentityRefs{}, discoveryGovernanceValidatedInput{}, auth.Principal{UserID: actor})
		}
		if err := save(first, "Pending"); err != nil {
			t.Fatal(err)
		}

		// A different actor alone is a new decision. Concurrent retries are not.
		var group errgroup.Group
		for range 4 {
			group.Go(func() error { return save(second, "Pending") })
		}
		if err := group.Wait(); err != nil {
			t.Fatal(err)
		}

		// Fail the subsequent risk write after both governance writes succeeded.
		if _, err := pool.Exec(ctx, `ALTER TABLE saas_app_risk_read_models ADD CONSTRAINT reject_refresh CHECK (false) NOT VALID`); err != nil {
			t.Fatal(err)
		}
		if err := save(first, "Rejected"); err == nil || !strings.Contains(err.Error(), "reject_refresh") {
			t.Fatalf("expected risk refresh failure, got %v", err)
		}
		if row := getDiscoveryAppByIDForTest(t, ctx, q, h, appID); row.Notes != "Pending" {
			t.Fatalf("notes after rollback = %q, want Pending", row.Notes)
		}
		history := discoveryDecisionHistory(t, ctx, q, appID)
		if len(history) != 2 || history[0].ChangedByAuthUserEmail != "second@example.com" || history[1].ChangedByAuthUserEmail != "first@example.com" {
			t.Fatalf("want one decision per actor, got %+v", history)
		}
	})
}

func TestHandleDiscoveryAppGovernanceUpdateValidation(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindGitHub, true, configstore.GitHubConfig{
			Org:   "acme",
			Token: "github-token",
		})
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindDatadog, true, configstore.DatadogConfig{
			Site:   "datadoghq.com",
			APIKey: "api-key",
			AppKey: "app-key",
		})

		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindGitHub, "acme")
		datadogRunID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindDatadog, "datadoghq.com")
		currentID := insertCommandSearchDiscoveryApp(t, ctx, pool, q, runID, configstore.KindGitHub, "acme", "shadow-app", "Shadow App", "shadow.example.com", "Example", "shadow-app")
		unmanagedReplacementID := insertCommandSearchDiscoveryApp(t, ctx, pool, q, runID, configstore.KindGitHub, "acme", "reference-app", "Reference App", "reference.example.com", "Example", "reference-app")
		hiddenManagedReplacementID := insertCommandSearchDiscoveryApp(t, ctx, pool, q, datadogRunID, configstore.KindDatadog, "datadoghq.com", "hidden-app", "Hidden App", "hidden.example.com", "Example", "hidden-app")
		upsertDiscoveryPrimaryBinding(t, ctx, q, hiddenManagedReplacementID, configstore.KindDatadog, "datadoghq.com")
		if _, err := pool.Exec(ctx, `
			UPDATE connector_source_state
			SET discovery_enabled = false,
			    updated_at = now()
			WHERE source_kind = $1
			  AND source_name = $2
		`, configstore.KindDatadog, "datadoghq.com"); err != nil {
			t.Fatalf("disable datadog discovery source: %v", err)
		}

		adminUserID := insertDiscoveryAuthUser(t, ctx, pool, "admin@example.com", "admin")
		ownerID := insertCommandSearchIdentity(t, ctx, pool, "human", "owner@example.com", "Owner User")
		reviewOwnerID := insertCommandSearchIdentity(t, ctx, pool, "human", "reviewer@example.com", "Reviewer User")
		authoritativeDuplicateOwnerID := insertCommandSearchIdentity(t, ctx, pool, "human", "ambiguous-owner@example.com", "Authoritative Duplicate Owner")
		insertCommandSearchIdentity(t, ctx, pool, "human", "ambiguous-owner@example.com", "Other Duplicate Owner")
		authoritativeDuplicateAccountID := insertCommandSearchAccount(t, ctx, pool, runID, commandSearchAccountSeed{
			SourceKind:     configstore.KindGitHub,
			SourceName:     "acme",
			ExternalID:     "ambiguous-owner-gh",
			Email:          "ambiguous-owner@example.com",
			DisplayName:    "Authoritative Duplicate Owner",
			Status:         "active",
			AccountKind:    "human",
			EntityCategory: "user",
			RawJSON:        `{"status":"active"}`,
		})
		insertCommandSearchIdentityAccountLink(t, ctx, pool, authoritativeDuplicateOwnerID, authoritativeDuplicateAccountID)
		insertCommandSearchIdentitySourceSetting(t, ctx, pool, configstore.KindGitHub, "acme", true)

		provisionalOwnerID := insertCommandSearchIdentity(t, ctx, pool, "human", "provisional-owner@example.com", "Provisional Owner")
		if _, err := pool.Exec(ctx, `UPDATE identities SET resolution_state = 'provisional' WHERE id = $1`, provisionalOwnerID); err != nil {
			t.Fatalf("mark provisional owner identity: %v", err)
		}

		tests := []struct {
			name     string
			form     url.Values
			want     string
			wantBody []string
		}{
			{
				name: "review owner not found",
				form: url.Values{
					"owner_email":        []string{"owner@example.com"},
					"review_disposition": []string{"under_review"},
					"review_owner_email": []string{"missing@example.com"},
					"follow_up_due_date": []string{"2026-04-22"},
					"ticket_ref":         []string{"SEC-404"},
					"notes":              []string{"Keep this note"},
				},
				want: "Review owner not found",
				wantBody: []string{
					`value="owner@example.com"`,
					`value="missing@example.com"`,
					`value="2026-04-22"`,
					`value="SEC-404"`,
					"Keep this note",
				},
			},
			{
				name: "owner ambiguous despite authoritative source",
				form: url.Values{
					"owner_email":        []string{"ambiguous-owner@example.com"},
					"review_disposition": []string{"under_review"},
					"follow_up_due_date": []string{"2026-04-22"},
				},
				want: "Accountable owner email is ambiguous",
				wantBody: []string{
					`value="ambiguous-owner@example.com"`,
				},
			},
			{
				name: "owner email belongs only to a provisional identity",
				form: url.Values{
					"owner_email":        []string{"provisional-owner@example.com"},
					"review_disposition": []string{"under_review"},
					"follow_up_due_date": []string{"2026-04-22"},
				},
				want: "Accountable owner is provisional",
				wantBody: []string{
					`value="provisional-owner@example.com"`,
				},
			},
			{
				name: "owner required",
				form: url.Values{
					"review_disposition": []string{"sanctioned"},
				},
				want: "Owner required",
			},
			{
				name: "past due date rejected",
				form: url.Values{
					"owner_email":        []string{"owner@example.com"},
					"review_disposition": []string{"under_review"},
					"follow_up_due_date": []string{"2024-01-01"},
				},
				want: "Invalid due date",
				wantBody: []string{
					"Follow-up date must be today or in the future.",
					`value="2024-01-01"`,
				},
			},
			{
				name: "replacement required",
				form: url.Values{
					"owner_email":        []string{"owner@example.com"},
					"review_disposition": []string{"replace"},
				},
				want: "Replacement required",
			},
			{
				name: "replacement not found when unmanaged",
				form: url.Values{
					"owner_email":             []string{"owner@example.com"},
					"review_disposition":      []string{"replace"},
					"replacement_saas_app_id": []string{strconv.FormatInt(unmanagedReplacementID, 10)},
				},
				want: "Replacement not found",
			},
			{
				name: "replacement not found when outside discovery scope",
				form: url.Values{
					"owner_email":             []string{"owner@example.com"},
					"review_disposition":      []string{"replace"},
					"replacement_saas_app_id": []string{strconv.FormatInt(hiddenManagedReplacementID, 10)},
				},
				want: "Replacement not found",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				c, rec := newFormTestContext(http.MethodPost, "http://example.com/discovery/apps/"+strconv.FormatInt(currentID, 10)+"/governance", tc.form)
				(*c).SetPath("/discovery/apps/:id/governance")
				(*c).SetPathValues(echo.PathValues{{Name: "id", Value: strconv.FormatInt(currentID, 10)}})
				(*c).Set(authn.ContextKeyPrincipal, auth.Principal{UserID: adminUserID, Email: "admin@example.com", Role: "admin"})

				if err := h.HandleDiscoveryAppGovernanceUpdate(c); err != nil {
					t.Fatalf("HandleDiscoveryAppGovernanceUpdate(): %v", err)
				}
				if rec.Code != http.StatusOK {
					t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
				}
				body := rec.Body.String()
				assertContains(t, body, tc.want)
				assertContains(t, body, `id="discovery-governance-dialog"`)
				assertContains(t, body, `data-open`)
				for _, want := range tc.wantBody {
					assertContains(t, body, want)
				}
			})
		}

		t.Run("preserves cleared owners on validation error", func(t *testing.T) {
			if _, err := q.SaveSaaSAppReviewGovernance(ctx, gen.SaveSaaSAppReviewGovernanceParams{
				SaasAppID:             currentID,
				OwnerIdentityID:       pgtype.Int8{Int64: ownerID, Valid: true},
				ReviewOwnerIdentityID: pgtype.Int8{Int64: reviewOwnerID, Valid: true},
				ReviewDisposition:     "under_review",
				UpdatedByAuthUserID:   pgtype.Int8{Int64: adminUserID, Valid: true},
			}); err != nil {
				t.Fatalf("SaveSaaSAppReviewGovernance(): %v", err)
			}

			form := url.Values{
				"owner_email":        []string{""},
				"review_owner_email": []string{""},
				"review_disposition": []string{"under_review"},
				"follow_up_due_date": []string{"not-a-date"},
			}
			c, rec := newFormTestContext(http.MethodPost, "http://example.com/discovery/apps/"+strconv.FormatInt(currentID, 10)+"/governance", form)
			(*c).SetPath("/discovery/apps/:id/governance")
			(*c).SetPathValues(echo.PathValues{{Name: "id", Value: strconv.FormatInt(currentID, 10)}})
			(*c).Set(authn.ContextKeyPrincipal, auth.Principal{UserID: adminUserID, Email: "admin@example.com", Role: "admin"})

			if err := h.HandleDiscoveryAppGovernanceUpdate(c); err != nil {
				t.Fatalf("HandleDiscoveryAppGovernanceUpdate(): %v", err)
			}
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
			}
			body := rec.Body.String()
			assertContains(t, body, "Invalid due date")
			assertContains(t, body, `id="discovery-governance-dialog"`)
			assertContains(t, body, `data-open`)
			assertContains(t, body, `name="owner_email" value=""`)
			assertContains(t, body, `name="review_owner_email" value=""`)
			assertNotContains(t, body, `name="owner_email" value="owner@example.com"`)
			assertNotContains(t, body, `name="review_owner_email" value="reviewer@example.com"`)
		})
	})
}

func TestHandleDiscoveryAppGovernanceUpdateRequiresPrincipal(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindEntra, "tenant-1")
		appID := insertCommandSearchDiscoveryApp(t, ctx, pool, q, runID, configstore.KindEntra, "tenant-1", "shadow-app", "Shadow App", "shadow.example.com", "Example", "shadow-app")

		form := url.Values{
			"review_disposition": []string{"under_review"},
		}
		c, rec := newFormTestContext(http.MethodPost, "http://example.com/discovery/apps/"+strconv.FormatInt(appID, 10)+"/governance", form)
		(*c).SetPath("/discovery/apps/:id/governance")
		(*c).SetPathValues(echo.PathValues{{Name: "id", Value: strconv.FormatInt(appID, 10)}})

		if err := h.HandleDiscoveryAppGovernanceUpdate(c); err != nil {
			t.Fatalf("HandleDiscoveryAppGovernanceUpdate(): %v", err)
		}
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusForbidden, rec.Body.String())
		}
	})
}

func TestHandleDiscoveryAppShowRendersGovernanceForAdminAndViewer(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindEntra, "tenant-1")
		appID := insertCommandSearchDiscoveryApp(t, ctx, pool, q, runID, configstore.KindEntra, "tenant-1", "shadow-app", "Shadow App", "shadow.example.com", "Example", "shadow-app")

		adminUserID := insertDiscoveryAuthUser(t, ctx, pool, "admin@example.com", "admin")
		if _, err := q.SaveSaaSAppReviewGovernance(ctx, gen.SaveSaaSAppReviewGovernanceParams{
			SaasAppID:           appID,
			TicketRef:           "SEC-999",
			Notes:               "Escalated to app owner",
			ReviewDisposition:   "under_review",
			UpdatedByAuthUserID: pgtype.Int8{Int64: adminUserID, Valid: true},
		}); err != nil {
			t.Fatalf("SaveSaaSAppReviewGovernance(): %v", err)
		}

		viewerBody := renderDiscoveryAppShow(t, h, appID)
		assertContains(t, viewerBody, "Decision history")
		assertContains(t, viewerBody, "Governance changes require an admin account.")
		assertContains(t, viewerBody, `data-dialog-open="#discovery-governance-dialog"`)
		assertContains(t, viewerBody, `id="discovery-governance-dialog"`)

		adminBody := renderDiscoveryAppShowAsPrincipal(t, h, appID, auth.Principal{UserID: adminUserID, Email: "admin@example.com", Role: "admin"})
		assertContains(t, adminBody, "/discovery/apps/"+strconv.FormatInt(appID, 10)+"/governance")
		assertContains(t, adminBody, "Decision history")
		assertContains(t, adminBody, "SEC-999")
		assertContains(t, adminBody, `data-dialog-open="#discovery-governance-dialog"`)
	})
}

func TestHandleDiscoveryReplacementCandidatesOnlyReturnsManagedAlternatives(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindGitHub, true, configstore.GitHubConfig{
			Org:   "acme",
			Token: "github-token",
		})

		upsertCommandSearchConnectorConfig(t, ctx, pool, configstore.KindOkta, true, configstore.OktaConfig{
			Domain: "acme.okta.com", Token: "demo", DiscoveryEnabled: true,
		})
		_ = insertCommandSearchSyncRun(t, ctx, pool, configstore.KindGitHub, "acme")
		runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindOkta, "acme.okta.com")
		currentID := insertCommandSearchDiscoveryApp(t, ctx, pool, q, runID, configstore.KindOkta, "acme.okta.com", "current-app", "Current App", "current.example.com", "Example", "current-app")
		managedID := insertCommandSearchDiscoveryApp(t, ctx, pool, q, runID, configstore.KindOkta, "acme.okta.com", "approved-app", "Approved App", "approved.example.com", "Example", "approved-app")
		_ = insertCommandSearchDiscoveryApp(t, ctx, pool, q, runID, configstore.KindOkta, "acme.okta.com", "reference-app", "Reference App", "reference.example.com", "Example", "reference-app")
		upsertDiscoveryPrimaryBinding(t, ctx, q, managedID, configstore.KindGitHub, "acme")

		target := "http://example.com/discovery/apps/replacement-candidates?q=app&exclude_id=" + strconv.FormatInt(currentID, 10)
		c, rec := newTestContext(http.MethodGet, target)
		(*c).Set(authn.ContextKeyPrincipal, auth.Principal{UserID: 1, Email: "viewer@example.com", Role: "viewer"})

		if err := h.HandleDiscoveryReplacementCandidates(c); err != nil {
			t.Fatalf("HandleDiscoveryReplacementCandidates(): %v", err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}
		body := rec.Body.String()
		assertContains(t, body, "Approved App")
		assertNotContains(t, body, "Current App")
		assertNotContains(t, body, "Reference App")
	})
}

func renderDiscoveryAppShow(t *testing.T, h *Handlers, appID int64) string {
	t.Helper()

	return renderDiscoveryAppShowAsPrincipal(t, h, appID, auth.Principal{})
}

func renderDiscoveryAppShowAsPrincipal(t *testing.T, h *Handlers, appID int64, principal auth.Principal) string {
	t.Helper()

	target := "http://example.com/discovery/apps/" + strconv.FormatInt(appID, 10)
	c, rec := newTestContext(http.MethodGet, target)
	(*c).SetPath("/discovery/apps/:id")
	(*c).SetPathValues(echo.PathValues{{Name: "id", Value: strconv.FormatInt(appID, 10)}})
	if principal.UserID > 0 {
		(*c).Set(authn.ContextKeyPrincipal, principal)
	}

	if err := h.HandleDiscoveryAppShow(c); err != nil {
		t.Fatalf("HandleDiscoveryAppShow(%d): %v", appID, err)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
	}
	return rec.Body.String()
}

func renderDiscoveryApps(t *testing.T, h *Handlers, target string) string {
	t.Helper()

	c, rec := newTestContext(http.MethodGet, target)
	if err := h.HandleDiscoveryApps(c); err != nil {
		t.Fatalf("HandleDiscoveryApps(%s): %v", target, err)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
	}
	return rec.Body.String()
}

func newFormTestContext(method, target string, form url.Values) (*echo.Context, *httptest.ResponseRecorder) {
	e := echo.New()
	req := httptest.NewRequest(method, target, strings.NewReader(form.Encode()))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationForm)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)
	return c, rec
}

func upsertDiscoveryPrimaryBinding(t *testing.T, ctx context.Context, q *gen.Queries, appID int64, connectorKind, sourceName string) {
	t.Helper()

	if err := q.UpsertSaaSAppBinding(ctx, gen.UpsertSaaSAppBindingParams{
		SaasAppID:           appID,
		ConnectorKind:       connectorKind,
		ConnectorSourceName: sourceName,
		BindingSource:       "manual",
		Confidence:          1,
		IsPrimary:           true,
		CreatedByAuthUserID: pgtype.Int8{},
	}); err != nil {
		t.Fatalf("UpsertSaaSAppBinding %s/%s: %v", connectorKind, sourceName, err)
	}

	projector := readmodels.NewProjector(nil, q, readmodels.RefreshConfig{})
	if err := projector.RefreshConnectorSourceState(ctx); err != nil {
		t.Fatalf("RefreshConnectorSourceState(): %v", err)
	}
	if err := projector.RefreshSaaSAppRiskReadModelByID(ctx, appID); err != nil {
		t.Fatalf("RefreshSaaSAppRiskReadModelByID(%d): %v", appID, err)
	}
}

func discoveryDecisionHistory(t *testing.T, ctx context.Context, q *gen.Queries, appID int64) []gen.ListSaaSAppReviewDecisionsBySaaSAppIDRow {
	t.Helper()
	history, err := q.ListSaaSAppReviewDecisionsBySaaSAppID(ctx, gen.ListSaaSAppReviewDecisionsBySaaSAppIDParams{
		SaasAppID: appID, LimitRows: 10,
	})
	if err != nil {
		t.Fatalf("ListSaaSAppReviewDecisionsBySaaSAppID(%d): %v", appID, err)
	}
	return history
}

func getDiscoveryAppByIDForTest(t *testing.T, ctx context.Context, q *gen.Queries, h *Handlers, appID int64) gen.GetSaaSAppByIDRow {
	t.Helper()
	row, err := q.GetSaaSAppByID(ctx, appID)
	if err != nil {
		t.Fatalf("GetSaaSAppByID(%d): %v", appID, err)
	}
	return row
}

func insertDiscoveryAuthUser(t *testing.T, ctx context.Context, pool *pgxpool.Pool, email, role string) int64 {
	t.Helper()

	q := gen.New(pool)
	user, err := q.CreateAuthUser(ctx, gen.CreateAuthUserParams{
		Email:        email,
		PasswordHash: "test-password-hash",
		Role:         role,
		IsActive:     true,
	})
	if err != nil {
		t.Fatalf("CreateAuthUser(%q): %v", email, err)
	}
	return user.ID
}

// withoutLineBreakHints drops the optional breaks added inside long emails and
// identifiers, so assertions see the text a user reads.
func withoutLineBreakHints(body string) string {
	return strings.ReplaceAll(body, "<wbr>", "")
}

func assertContains(t *testing.T, body, want string) {
	t.Helper()
	if !strings.Contains(withoutLineBreakHints(body), want) {
		t.Fatalf("body missing %q: %s", want, body)
	}
}

func assertNotContains(t *testing.T, body, want string) {
	t.Helper()
	if strings.Contains(withoutLineBreakHints(body), want) {
		t.Fatalf("body unexpectedly contained %q: %s", want, body)
	}
}
