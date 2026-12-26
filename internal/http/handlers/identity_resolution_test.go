package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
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
)

func setIdentityResolutionHXRequest(c *echo.Context) {
	(*c).Request().Header.Set("HX-Request", "true")
}

func assertIdentityResolutionHXSuccess(t *testing.T, rec *httptest.ResponseRecorder, status string) {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
	}
	if body := rec.Body.String(); body != "" {
		t.Fatalf("body = %q, want empty HTMX mutation response", body)
	}
	trigger := rec.Header().Get("HX-Trigger")
	for _, want := range []string{`"osspm:toast"`, `"osspm:identity-resolution-changed"`, `"status":"` + status + `"`} {
		if !strings.Contains(trigger, want) {
			t.Fatalf("HX-Trigger missing %s: %s", want, trigger)
		}
	}
}

type resolutionCandidateSeed struct {
	externalID          string
	email               string
	displayName         string
	candidateEmail      string
	candidateName       string
	withProvisional     bool
	markProvisional     bool
	linkProvisional     bool
	provisionalName     string
	matchReason         string
	ambiguityKey        string
	resolverFingerprint string
}

type seededResolutionCandidate struct {
	accountID           int64
	candidateIdentityID int64
	provisionalID       int64
	candidate           gen.UpsertIdentityMatchCandidateRow
}

func seedResolutionCandidate(t *testing.T, ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, opts resolutionCandidateSeed) seededResolutionCandidate {
	t.Helper()

	if opts.externalID == "" {
		opts.externalID = "ambiguous-user"
	}
	if opts.email == "" {
		opts.email = "ambiguous@example.com"
	}
	if opts.displayName == "" {
		opts.displayName = "Ambiguous User"
	}
	if opts.candidateEmail == "" {
		opts.candidateEmail = opts.email
	}
	if opts.candidateName == "" {
		opts.candidateName = "Candidate"
	}
	if opts.provisionalName == "" {
		opts.provisionalName = "Provisional"
	}
	if opts.matchReason == "" {
		opts.matchReason = "ambiguous_primary_email"
	}
	if opts.resolverFingerprint == "" {
		opts.resolverFingerprint = "candidate"
	}

	runID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindGitHub, "acme")
	accountID := insertCommandSearchAccount(t, ctx, pool, runID, commandSearchAccountSeed{
		SourceKind:     configstore.KindGitHub,
		SourceName:     "acme",
		ExternalID:     opts.externalID,
		Email:          opts.email,
		DisplayName:    opts.displayName,
		Status:         "active",
		AccountKind:    "human",
		EntityCategory: "user",
		RawJSON:        `{}`,
	})
	candidateIdentity := insertCommandSearchIdentity(t, ctx, pool, "human", opts.candidateEmail, opts.candidateName)

	var provisionalID int64
	var provisionalRef pgtype.Int8
	if opts.withProvisional {
		provisionalID = insertCommandSearchIdentity(t, ctx, pool, "human", opts.email, opts.provisionalName)
		if opts.markProvisional {
			if _, err := pool.Exec(ctx, `UPDATE identities SET resolution_state = 'provisional' WHERE id = $1`, provisionalID); err != nil {
				t.Fatalf("mark provisional identity: %v", err)
			}
		}
		if opts.linkProvisional {
			insertCommandSearchIdentityAccountLink(t, ctx, pool, provisionalID, accountID)
		}
		provisionalRef = pgtype.Int8{Int64: provisionalID, Valid: true}
	}

	var ambiguityKey pgtype.Text
	if opts.ambiguityKey != "" {
		ambiguityKey = pgtype.Text{String: opts.ambiguityKey, Valid: true}
	}

	candidate, err := q.UpsertIdentityMatchCandidate(ctx, gen.UpsertIdentityMatchCandidateParams{
		AccountID:             accountID,
		CandidateIdentityID:   candidateIdentity,
		ProvisionalIdentityID: provisionalRef,
		ConfidenceBand:        "conflict",
		Score:                 40,
		MatchReason:           opts.matchReason,
		AmbiguityKey:          ambiguityKey,
		ResolverVersion:       "test",
		ResolverFingerprint:   opts.resolverFingerprint,
	})
	if err != nil {
		t.Fatalf("UpsertIdentityMatchCandidate(): %v", err)
	}
	return seededResolutionCandidate{
		accountID:           accountID,
		candidateIdentityID: candidateIdentity,
		provisionalID:       provisionalID,
		candidate:           candidate,
	}
}

func newResolutionCandidateActionContext(candidateID int64, action, query string, withAdmin bool) (*echo.Context, *httptest.ResponseRecorder) {
	idStr := strconv.FormatInt(candidateID, 10)
	target := "http://example.com/identity-resolution/candidates/" + idStr + "/" + action
	if query != "" {
		target += "?" + query
	}
	c, rec := newTestContext(http.MethodPost, target)
	(*c).SetPath("/identity-resolution/candidates/:id/" + action)
	(*c).SetPathValues(echo.PathValues{{Name: "id", Value: idStr}})
	if withAdmin {
		(*c).Set(authn.ContextKeyPrincipal, auth.Principal{UserID: 1, Email: "admin@example.com", Role: "admin"})
	}
	setIdentityResolutionHXRequest(c)
	return c, rec
}

func TestHandleIdentityResolutionReviewSkipsEmptyFilteredPage(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		seedResolutionCandidate(t, ctx, pool, q, resolutionCandidateSeed{displayName: "Conflict User"})
		review := func(group string, wantStatus int) string {
			t.Helper()
			c, rec := newTestContext(http.MethodGet, "/identity-resolution?group="+group+"&page=99")
			c.SetPath("/identity-resolution")
			if err := h.HandleIdentityResolutionReview(c); err != nil {
				t.Fatal(err)
			}
			if rec.Code != wantStatus {
				t.Fatalf("group=%s: status = %d, want %d", group, rec.Code, wantStatus)
			}
			return rec.Body.String()
		}

		h.Q = gen.New(failingIdentityQuery{pool, "ListIdentityMatchCandidateDetailsByFilters"})
		body := review("exact", http.StatusOK)
		assertContains(t, body, "No pending candidates match this filter.")
		assertNotContains(t, body, "Conflict User")
		assertNotContains(t, body, "page=99")
		review("conflict", http.StatusInternalServerError)

		h.Q = q
		assertContains(t, review("conflict", http.StatusOK), "Conflict User")
	})
}

func TestHandleIdentityResolutionReviewRendersPendingCandidateEvidenceAndActions(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		seeded := seedResolutionCandidate(t, ctx, pool, q, resolutionCandidateSeed{
			candidateName:   "Candidate User",
			withProvisional: true,
			markProvisional: true,
			linkProvisional: true,
			provisionalName: "Provisional User",
			ambiguityKey:    "email:ambiguous@example.com",
		})
		if _, err := q.UpsertCandidateLinkEvidence(ctx, gen.UpsertCandidateLinkEvidenceParams{
			AccountID:     seeded.accountID,
			CandidateID:   seeded.candidate.ID,
			EvidenceType:  "negative_ambiguous_email",
			EvidenceKey:   "primary_email",
			AccountValue:  pgtype.Text{String: "ambiguous@example.com", Valid: true},
			IdentityValue: pgtype.Text{String: "ambiguous@example.com", Valid: true},
			SourceKind:    pgtype.Text{String: configstore.KindGitHub, Valid: true},
			SourceName:    pgtype.Text{String: "acme", Valid: true},
			Strength:      -50,
			IsPositive:    false,
		}); err != nil {
			t.Fatalf("UpsertCandidateLinkEvidence(): %v", err)
		}

		c, rec := newTestContext(http.MethodGet, "http://example.com/identity-resolution")
		(*c).SetPath("/identity-resolution")
		(*c).Set(authn.ContextKeyPrincipal, auth.Principal{UserID: 1, Email: "admin@example.com", Role: "admin"})

		if err := h.HandleIdentityResolutionReview(c); err != nil {
			t.Fatalf("HandleIdentityResolutionReview(): %v", err)
		}
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
		}
		idStr := strconv.FormatInt(seeded.candidate.ID, 10)
		body := rec.Body.String()
		for _, want := range []string{
			"Current identity",
			"Proposed identity",
			"Accept and link",
			"Classify account",
			"Ambiguous User",
			"Candidate User",
			"Provisional User",
			"Evidence",
			"Negative ambiguous email",
			"/identity-resolution/candidates/" + idStr + "/accept",
			"/identity-resolution/candidates/" + idStr + "/reject",
			"/identity-resolution/candidates/" + idStr + "/mark-service",
			"/identity-resolution/candidates/" + idStr + "/mark-shared",
			"Accept + merge",
		} {
			assertContains(t, body, want)
		}
	})
}

func TestHandleIdentityResolutionCandidateAcceptHTMXConflictUsesTriggerNoRedirect(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		seeded := seedResolutionCandidate(t, ctx, pool, q, resolutionCandidateSeed{
			externalID:          "already-reviewed-user",
			email:               "reviewed@example.com",
			displayName:         "Already Reviewed User",
			candidateName:       "Reviewed Candidate",
			resolverFingerprint: "reviewed-candidate",
		})
		if applied, err := q.RejectIdentityMatchCandidate(ctx, gen.RejectIdentityMatchCandidateParams{
			ReviewedBy: pgtype.Text{String: "admin@example.com", Valid: true},
			ReviewNote: []byte("stale"),
			ID:         seeded.candidate.ID,
		}); err != nil || !applied {
			t.Fatalf("RejectIdentityMatchCandidate() = (%v, %v), want (true, nil)", applied, err)
		}

		c, rec := newResolutionCandidateActionContext(seeded.candidate.ID, "accept", "", true)
		if err := h.HandleIdentityResolutionCandidateAccept(c); err != nil {
			t.Fatalf("HandleIdentityResolutionCandidateAccept(): %v", err)
		}
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusConflict, rec.Body.String())
		}
		if rec.Body.String() != "" {
			t.Fatalf("body = %q, want empty HTMX conflict response", rec.Body.String())
		}
		trigger := rec.Header().Get("HX-Trigger")
		for _, want := range []string{`"osspm:toast"`, `"osspm:identity-resolution-changed"`, `"status":"conflict"`} {
			if !strings.Contains(trigger, want) {
				t.Fatalf("HX-Trigger = %q, missing %s", trigger, want)
			}
		}
		if got := rec.Header().Get("HX-Redirect"); got != "" {
			t.Fatalf("HX-Redirect = %q, want empty", got)
		}
	})
}

func TestHandleIdentityResolutionCandidateAcceptLinksAccountAndSupersedesCompetingCandidates(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		seeded := seedResolutionCandidate(t, ctx, pool, q, resolutionCandidateSeed{
			candidateName:       "Candidate A",
			withProvisional:     true,
			ambiguityKey:        "email:ambiguous@example.com",
			resolverFingerprint: "candidate-a",
		})
		candidateB := insertCommandSearchIdentity(t, ctx, pool, "human", "ambiguous@example.com", "Candidate B")
		competing, err := q.UpsertIdentityMatchCandidate(ctx, gen.UpsertIdentityMatchCandidateParams{
			AccountID:             seeded.accountID,
			CandidateIdentityID:   candidateB,
			ProvisionalIdentityID: pgtype.Int8{Int64: seeded.provisionalID, Valid: true},
			ConfidenceBand:        "conflict",
			Score:                 40,
			MatchReason:           "ambiguous_primary_email",
			AmbiguityKey:          pgtype.Text{String: "email:ambiguous@example.com", Valid: true},
			ResolverVersion:       "test",
			ResolverFingerprint:   "candidate-b",
		})
		if err != nil {
			t.Fatalf("UpsertIdentityMatchCandidate(competing): %v", err)
		}

		c, rec := newResolutionCandidateActionContext(seeded.candidate.ID, "accept", "", false)
		if err := h.HandleIdentityResolutionCandidateAccept(c); err != nil {
			t.Fatalf("HandleIdentityResolutionCandidateAccept(): %v", err)
		}
		assertIdentityResolutionHXSuccess(t, rec, "accepted")

		link, err := q.GetIdentityAccountLinkByAccountID(ctx, seeded.accountID)
		if err != nil {
			t.Fatalf("GetIdentityAccountLinkByAccountID(): %v", err)
		}
		if link.IdentityID != seeded.candidateIdentityID || link.LinkState != "manual_confirmed" {
			t.Fatalf("link = (%d, %q), want (%d, manual_confirmed)", link.IdentityID, link.LinkState, seeded.candidateIdentityID)
		}

		acceptedAfter, err := q.GetIdentityMatchCandidate(ctx, seeded.candidate.ID)
		if err != nil {
			t.Fatalf("GetIdentityMatchCandidate(accepted): %v", err)
		}
		if acceptedAfter.Status != "accepted" {
			t.Fatalf("accepted candidate status = %q, want accepted", acceptedAfter.Status)
		}
		competingAfter, err := q.GetIdentityMatchCandidate(ctx, competing.ID)
		if err != nil {
			t.Fatalf("GetIdentityMatchCandidate(competing): %v", err)
		}
		if competingAfter.Status != "superseded" {
			t.Fatalf("competing candidate status = %q, want superseded", competingAfter.Status)
		}
	})
}

func TestHandleIdentityResolutionCandidateAcceptCanMergeProvisionalIdentity(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		seeded := seedResolutionCandidate(t, ctx, pool, q, resolutionCandidateSeed{
			candidateEmail:  "target@example.com",
			candidateName:   "Target",
			withProvisional: true,
			markProvisional: true,
			linkProvisional: true,
		})
		if _, err := q.UpsertIdentityEmail(ctx, gen.UpsertIdentityEmailParams{
			IdentityID:        seeded.provisionalID,
			Email:             "ambiguous@example.com",
			NormalizedEmail:   "ambiguous@example.com",
			EmailKind:         "primary",
			VerificationState: "observed",
			LifecycleState:    "active",
			IsPrimary:         true,
		}); err != nil {
			t.Fatalf("UpsertIdentityEmail(provisional): %v", err)
		}

		c, rec := newResolutionCandidateActionContext(seeded.candidate.ID, "accept", "merge_provisional=true", true)
		if err := h.HandleIdentityResolutionCandidateAccept(c); err != nil {
			t.Fatalf("HandleIdentityResolutionCandidateAccept(): %v", err)
		}
		assertIdentityResolutionHXSuccess(t, rec, "accepted")

		redirect, err := q.GetIdentityMergeRedirect(ctx, seeded.provisionalID)
		if err != nil {
			t.Fatalf("GetIdentityMergeRedirect(): %v", err)
		}
		if redirect.TargetIdentityID != seeded.candidateIdentityID {
			t.Fatalf("redirect target = %d, want %d", redirect.TargetIdentityID, seeded.candidateIdentityID)
		}
		source, err := q.GetIdentityForIdentityResolutionUpdate(ctx, seeded.provisionalID)
		if err != nil {
			t.Fatalf("GetIdentityForIdentityResolutionUpdate(source): %v", err)
		}
		if source.ResolutionState != "merged" {
			t.Fatalf("source resolution state = %q, want merged", source.ResolutionState)
		}
		matches, err := q.FindIdentitiesByNormalizedEmail(ctx, gen.FindIdentitiesByNormalizedEmailParams{
			NormalizedEmail: "ambiguous@example.com",
			LifecycleState:  "active",
		})
		if err != nil {
			t.Fatalf("FindIdentitiesByNormalizedEmail(): %v", err)
		}
		if len(matches) != 1 || matches[0].ID != seeded.candidateIdentityID {
			t.Fatalf("active alias matches = %+v, want only target identity %d", matches, seeded.candidateIdentityID)
		}
		resolved, err := q.FindUnambiguousIdentityByPrimaryEmail(ctx, "ambiguous@example.com")
		if err != nil {
			t.Fatalf("FindUnambiguousIdentityByPrimaryEmail(merged identity email): %v", err)
		}
		if resolved.ID != seeded.candidateIdentityID {
			t.Fatalf("resolved identity ID = %d, want target %d", resolved.ID, seeded.candidateIdentityID)
		}
	})
}

func TestHandleIdentityResolutionCandidateAcceptDoesNotAutoMergeEmptyProvisional(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		seeded := seedResolutionCandidate(t, ctx, pool, q, resolutionCandidateSeed{
			candidateEmail:  "target@example.com",
			candidateName:   "Target",
			withProvisional: true,
			markProvisional: true,
			linkProvisional: true,
		})

		// Note: no merge_provisional query param. Accept should only relink the
		// account; merging the provisional shell is an explicit operator action.
		c, rec := newResolutionCandidateActionContext(seeded.candidate.ID, "accept", "", true)
		if err := h.HandleIdentityResolutionCandidateAccept(c); err != nil {
			t.Fatalf("HandleIdentityResolutionCandidateAccept(): %v", err)
		}
		assertIdentityResolutionHXSuccess(t, rec, "accepted")

		source, err := q.GetIdentityForIdentityResolutionUpdate(ctx, seeded.provisionalID)
		if err != nil {
			t.Fatalf("GetIdentityForIdentityResolutionUpdate(source): %v", err)
		}
		if source.ResolutionState != "provisional" {
			t.Fatalf("source resolution state = %q, want provisional", source.ResolutionState)
		}
	})
}

func TestHandleIdentityResolutionCandidateMarkServiceClassifiesCurrentRollupAndRejectsCandidates(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		seeded := seedResolutionCandidate(t, ctx, pool, q, resolutionCandidateSeed{
			externalID:    "ci-account",
			email:         "owner@example.com",
			displayName:   "CI Account",
			candidateName: "Human Candidate",
			matchReason:   "service_shared_warning",
		})
		currentIdentity := insertCommandSearchIdentity(t, ctx, pool, "human", "owner@example.com", "Current Rollup")
		insertCommandSearchIdentityAccountLink(t, ctx, pool, currentIdentity, seeded.accountID)

		c, rec := newResolutionCandidateActionContext(seeded.candidate.ID, "mark-service", "relationship_type=custodian", false)
		if err := h.HandleIdentityResolutionCandidateMarkService(c); err != nil {
			t.Fatalf("HandleIdentityResolutionCandidateMarkService(): %v", err)
		}
		assertIdentityResolutionHXSuccess(t, rec, "classified")

		account, err := q.GetAccountForIdentityResolutionUpdate(ctx, seeded.accountID)
		if err != nil {
			t.Fatalf("GetAccountForIdentityResolutionUpdate(): %v", err)
		}
		if account.AccountKind != "service" || account.EntityCategory != "service_account" {
			t.Fatalf("account classification = %q/%q, want service/service_account", account.AccountKind, account.EntityCategory)
		}
		identity, err := q.GetIdentityForIdentityResolutionUpdate(ctx, currentIdentity)
		if err != nil {
			t.Fatalf("GetIdentityForIdentityResolutionUpdate(): %v", err)
		}
		if identity.Kind != "service" || identity.IdentityKind != "service" || identity.ResolutionState != "confirmed" {
			t.Fatalf("identity classification = %q/%q/%q, want service/service/confirmed", identity.Kind, identity.IdentityKind, identity.ResolutionState)
		}
		link, err := q.GetIdentityAccountLinkByAccountID(ctx, seeded.accountID)
		if err != nil {
			t.Fatalf("GetIdentityAccountLinkByAccountID(): %v", err)
		}
		if link.LinkReason != "manual_service" || link.LinkState != "manual_confirmed" {
			t.Fatalf("link reason/state = %q/%q, want manual_service/manual_confirmed", link.LinkReason, link.LinkState)
		}
		after, err := q.GetIdentityMatchCandidate(ctx, seeded.candidate.ID)
		if err != nil {
			t.Fatalf("GetIdentityMatchCandidate(): %v", err)
		}
		if after.Status != "rejected" {
			t.Fatalf("candidate status = %q, want rejected", after.Status)
		}
		relationships, err := q.ListAccountIdentityRelationships(ctx, gen.ListAccountIdentityRelationshipsParams{
			AccountID:      seeded.accountID,
			LifecycleState: "active",
		})
		if err != nil {
			t.Fatalf("ListAccountIdentityRelationships(): %v", err)
		}
		if len(relationships) != 1 || relationships[0].IdentityID != seeded.candidateIdentityID || relationships[0].RelationshipType != "custodian" {
			t.Fatalf("relationships = %+v, want single candidate custodian", relationships)
		}
	})
}

func TestHandleIdentityResolutionCandidateReject(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		id := seedResolutionCandidate(t, ctx, pool, q, resolutionCandidateSeed{}).candidate.ID
		reject := func(target int64, query string, status int) *httptest.ResponseRecorder {
			t.Helper()
			c, rec := newResolutionCandidateActionContext(target, "reject", query, true)
			c.Request().Header.Set("HX-Prompt", "fallback")
			if err := h.HandleIdentityResolutionCandidateReject(c); err != nil {
				t.Fatal(err)
			}
			if rec.Code != status {
				t.Fatalf("reject %d (%q): status = %d, want %d", target, query, rec.Code, status)
			}
			return rec
		}

		reject(id+1, "", http.StatusNotFound)
		for _, note := range []string{"review_note=%00", "review_note=%FF"} {
			reject(id+1, note, http.StatusNotFound)
			reject(id, note, http.StatusInternalServerError)
		}
		rec := reject(id, "reviewed_by=spoof@example.com&review_note=+different+person+", http.StatusOK)
		assertIdentityResolutionHXSuccess(t, rec, "rejected")
		for _, note := range []string{"", "review_note=%00", "review_note=%FF"} {
			rec := reject(id, note, http.StatusConflict)
			if !strings.Contains(rec.Header().Get("HX-Trigger"), `"status":"conflict"`) {
				t.Fatal("duplicate rejection did not signal a conflict")
			}
		}

		after, err := q.GetIdentityMatchCandidate(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if after.Status != "rejected" || !after.ReviewedAt.Valid || after.ReviewNote.String != "different person" {
			t.Fatalf("unexpected review after duplicate rejection: %+v", after)
		}
		if !after.ReviewedBy.Valid || after.ReviewedBy.String != "admin@example.com" {
			t.Fatalf("reviewed_by = %+v, want authenticated principal", after.ReviewedBy)
		}
	})
}

func TestHandleIdentityResolutionCandidateRejectNoteFallback(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		for _, tc := range []struct{ prompt, want string }{{"  résumé  ", "résumé"}, {"", "existing"}} {
			id := seedResolutionCandidate(t, ctx, pool, q, resolutionCandidateSeed{externalID: tc.want}).candidate.ID
			if _, err := pool.Exec(ctx, "UPDATE identity_match_candidates SET review_note = 'existing' WHERE id = $1", id); err != nil {
				t.Fatal(err)
			}
			c, rec := newResolutionCandidateActionContext(id, "reject", "review_note=+", true)
			c.Request().Header.Set("HX-Prompt", tc.prompt)
			if err := h.HandleIdentityResolutionCandidateReject(c); err != nil {
				t.Fatal(err)
			}
			assertIdentityResolutionHXSuccess(t, rec, "rejected")
			after, err := q.GetIdentityMatchCandidate(ctx, id)
			if err != nil || after.ReviewNote.String != tc.want {
				t.Fatalf("review note = %q, want %q (err=%v)", after.ReviewNote.String, tc.want, err)
			}
		}
	})
}

func TestHandleIdentityResolutionCandidateRejectWaitsForApproval(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		id := seedResolutionCandidate(t, ctx, pool, q, resolutionCandidateSeed{}).candidate.ID
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		approval := gen.AcceptIdentityMatchCandidateParams{
			ID:         id,
			ReviewedBy: pgtype.Text{String: "other@example.com", Valid: true},
			ReviewNote: pgtype.Text{String: "confirmed", Valid: true},
		}
		if err := q.WithTx(tx).AcceptIdentityMatchCandidate(ctx, approval); err != nil {
			t.Fatal(err)
		}

		c, rec := newResolutionCandidateActionContext(id, "reject", "review_note=wrong", true)
		c.SetRequest(c.Request().WithContext(ctx))
		done := make(chan error, 1)
		go func() { done <- h.HandleIdentityResolutionCandidateReject(c) }()

		// Commit only once PostgreSQL confirms the rejection is waiting on this transaction.
		waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		for {
			var blocked bool
			if err := tx.QueryRow(waitCtx, `
				SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted
					AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))`).Scan(&blocked); err != nil {
				t.Fatalf("waiting for blocked rejection: %v", err)
			}
			if blocked {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil || rec.Code != http.StatusConflict {
			t.Fatalf("reject after approval: status = %d, err = %v", rec.Code, err)
		}
		after, err := q.GetIdentityMatchCandidate(ctx, id)
		if err != nil || after.Status != "accepted" || after.ReviewedBy != approval.ReviewedBy || after.ReviewNote != approval.ReviewNote {
			t.Fatalf("approval lost: %+v, err = %v", after, err)
		}
	})
}

func TestHandleIdentityMatchCandidateAcceptProvisionalMergeConflictReturns409(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *gen.Queries, h *Handlers) {
		// Seed candidate whose provisional_identity_id is already confirmed (not provisional).
		seeded := seedResolutionCandidate(t, ctx, pool, q, resolutionCandidateSeed{
			withProvisional: true,
			markProvisional: false,
		})

		c, rec := newResolutionCandidateActionContext(seeded.candidate.ID, "accept", "merge_provisional=true", true)
		if err := h.HandleIdentityResolutionCandidateAccept(c); err != nil {
			t.Fatalf("HandleIdentityResolutionCandidateAccept(): %v", err)
		}
		if rec.Code != http.StatusConflict {
			t.Fatalf("status = %d, want %d (409 Conflict for non-provisional merge source); body=%s", rec.Code, http.StatusConflict, rec.Body.String())
		}
	})
}

func TestHandleResourceShowNormalizesSourceKind(t *testing.T) {
	withCommandSearchTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, _ *gen.Queries, h *Handlers) {
		ghRunID := insertCommandSearchSyncRun(t, ctx, pool, configstore.KindGitHub, "acme")
		ghAccID := insertCommandSearchAccount(t, ctx, pool, ghRunID, commandSearchAccountSeed{
			SourceKind:     "github",
			SourceName:     "acme",
			ExternalID:     "octo-alice",
			Email:          "alice@example.com",
			DisplayName:    "Alice Octo",
			Status:         "active",
			AccountKind:    "human",
			EntityCategory: "user",
			RawJSON:        `{"status":"active"}`,
		})
		if _, err := pool.Exec(ctx, `
			INSERT INTO entitlements (app_user_id, kind, resource, permission, raw_json, seen_in_run_id, seen_at, last_observed_run_id, last_observed_at, updated_at)
			VALUES ($1, 'repository_permission', 'repository:acme/api', 'ADMIN', '{}'::jsonb, $2, now(), $2, now(), now())
		`, ghAccID, ghRunID); err != nil {
			t.Fatalf("insert github entitlement: %v", err)
		}

		awsRunID := insertCommandSearchSyncRun(t, ctx, pool, "aws", "prod")
		awsAccID := insertCommandSearchAccount(t, ctx, pool, awsRunID, commandSearchAccountSeed{
			SourceKind:     "aws",
			SourceName:     "prod",
			ExternalID:     "aws-bob",
			Email:          "bob@example.com",
			DisplayName:    "Bob AWS",
			Status:         "active",
			AccountKind:    "human",
			EntityCategory: "user",
			RawJSON:        `{"status":"active"}`,
		})
		if _, err := pool.Exec(ctx, `
			INSERT INTO entitlements (app_user_id, kind, resource, permission, raw_json, seen_in_run_id, seen_at, last_observed_run_id, last_observed_at, updated_at)
			VALUES ($1, 'aws_permission_set', 'aws_account:123456789012', 'AdministratorAccess', '{}'::jsonb, $2, now(), $2, now(), now())
		`, awsAccID, awsRunID); err != nil {
			t.Fatalf("insert aws entitlement: %v", err)
		}

		for _, tc := range []struct {
			name         string
			sourceKind   string
			sourceName   string
			resourceKind string
			externalID   string
			wantBody     string
		}{
			{
				name:         "mixed case github",
				sourceKind:   "GitHub",
				sourceName:   "acme",
				resourceKind: "repository",
				externalID:   "acme/api",
				wantBody:     "Alice Octo",
			},
			{
				name:         "aws_identity_center alias normalized to aws",
				sourceKind:   "AWS_IDENTITY_CENTER",
				sourceName:   "prod",
				resourceKind: "aws_account",
				externalID:   "123456789012",
				wantBody:     "Bob AWS",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodGet, "http://example.com/resources/"+tc.sourceKind+"/"+tc.sourceName+"/"+tc.resourceKind+"/"+tc.externalID, nil)
				rec := httptest.NewRecorder()
				e := echo.New()
				c := e.NewContext(req, rec)
				c.SetPath("/resources/:sourceKind/:sourceName/:resourceKind/*")
				c.SetPathValues(echo.PathValues{
					{Name: "sourceKind", Value: tc.sourceKind},
					{Name: "sourceName", Value: tc.sourceName},
					{Name: "resourceKind", Value: tc.resourceKind},
					{Name: "*", Value: tc.externalID},
				})
				if err := h.HandleResourceShow(c); err != nil {
					t.Fatalf("HandleResourceShow(): %v", err)
				}
				if rec.Code != http.StatusOK {
					t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
				}
				if !strings.Contains(rec.Body.String(), tc.wantBody) {
					t.Fatalf("response missing %q", tc.wantBody)
				}
			})
		}
	})
}
