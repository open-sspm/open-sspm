package gen

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestIdentityResolutionCoreSchemaAllowsAmbiguousEmailsButExclusiveAnchors(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries) {
		runID := insertSyncRun(t, ctx, pool, "seed", "identity-resolution")
		accountA := insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "okta", SourceName: "acme.okta.com", ExternalID: "00u1", Email: "shared@example.com", DisplayName: "Shared A", Status: "active", AccountKind: "human", EntityCategory: "user", RawJSON: `{"id":"00u1"}`})
		accountB := insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "github", SourceName: "acme", ExternalID: "gh-1", Email: "shared@example.com", DisplayName: "Shared B", Status: "active", AccountKind: "human", EntityCategory: "user", RawJSON: `{"id":"gh-1"}`})
		identityA := insertIdentity(t, ctx, pool, "human", "shared@example.com", "Shared A")
		identityB := insertIdentity(t, ctx, pool, "human", "shared@example.com", "Shared B")

		changed, err := q.UpsertIdentityEmail(ctx, UpsertIdentityEmailParams{
			IdentityID: identityA, Email: "Shared@Example.com", NormalizedEmail: "Shared@Example.com",
			EmailKind: "primary", VerificationState: "verified_authoritative", LifecycleState: "active", IsPrimary: true,
			SourceKind: pgtype.Text{String: "okta", Valid: true}, SourceName: pgtype.Text{String: "acme.okta.com", Valid: true}, SourceAccountID: pgtype.Int8{Int64: accountA, Valid: true},
		})
		if err != nil || !changed {
			t.Fatalf("UpsertIdentityEmail(identity A) = (%v, %v), want (true, nil)", changed, err)
		}
		changed, err = q.UpsertIdentityEmail(ctx, UpsertIdentityEmailParams{
			IdentityID: identityA, Email: "shared@example.com", NormalizedEmail: "shared@example.com",
			EmailKind: "login", VerificationState: "observed", LifecycleState: "active", IsPrimary: false,
			SourceKind: pgtype.Text{String: "github", Valid: true}, SourceName: pgtype.Text{String: "acme", Valid: true}, SourceAccountID: pgtype.Int8{Int64: accountB, Valid: true},
		})
		if err != nil || !changed {
			t.Fatalf("UpsertIdentityEmail(new provenance) = (%v, %v), want (true, nil)", changed, err)
		}
		emails, err := q.ListIdentityEmails(ctx, identityA)
		if err != nil || len(emails) != 1 || emails[0].NormalizedEmail != "shared@example.com" ||
			emails[0].EmailKind != "primary" || emails[0].VerificationState != "verified_authoritative" || !emails[0].IsPrimary {
			t.Fatalf("lower-trust replay = (%+v, %v), want primary verified_authoritative preserved", emails, err)
		}
		if _, err := q.UpsertIdentityEmail(ctx, UpsertIdentityEmailParams{
			IdentityID: identityB, Email: "shared@example.com", NormalizedEmail: "shared@example.com",
			EmailKind: "primary", VerificationState: "observed", LifecycleState: "active", IsPrimary: true,
			SourceKind: pgtype.Text{String: "github", Valid: true}, SourceName: pgtype.Text{String: "acme", Valid: true}, SourceAccountID: pgtype.Int8{Int64: accountB, Valid: true},
		}); err != nil {
			t.Fatalf("UpsertIdentityEmail(identity B duplicate global email): %v", err)
		}

		matches, err := q.FindIdentitiesByNormalizedEmail(ctx, FindIdentitiesByNormalizedEmailParams{
			NormalizedEmail: "shared@example.com", LifecycleState: "active",
		})
		if err != nil || len(matches) != 2 {
			t.Fatalf("FindIdentitiesByNormalizedEmail() = (len=%d, %v), want (2, nil)", len(matches), err)
		}
		_, primaryErr := pool.Exec(ctx, `
			INSERT INTO identity_emails (identity_id, email, normalized_email, email_kind, verification_state, lifecycle_state, is_primary)
			VALUES ($1, 'other@example.com', 'other@example.com', 'primary', 'manual', 'active', true)
		`, identityA)
		assertUniqueViolation(t, primaryErr, "second active primary email")

		if _, err := q.UpsertAccountAnchor(ctx, UpsertAccountAnchorParams{
			AccountID: accountA, SourceKind: "okta", SourceName: "acme.okta.com",
			AnchorKind: "okta_user_id", Issuer: "okta:acme.okta.com", AnchorValue: "00U1", NormalizedAnchorValue: "00U1", ExtractionMethod: "connector",
		}); err != nil {
			t.Fatalf("UpsertAccountAnchor(account A): %v", err)
		}
		if _, err := q.UpsertAccountAnchor(ctx, UpsertAccountAnchorParams{
			AccountID: accountB, SourceKind: "github", SourceName: "acme",
			AnchorKind: "okta_user_id", Issuer: "okta:acme.okta.com", AnchorValue: "00U1", NormalizedAnchorValue: "00U1", ExtractionMethod: "backfill",
		}); err != nil {
			t.Fatalf("UpsertAccountAnchor(account B duplicate observed anchor): %v", err)
		}

		if _, err := q.UpsertIdentityAnchor(ctx, UpsertIdentityAnchorParams{
			IdentityID: identityA, AnchorKind: "okta_user_id", Issuer: "okta:acme.okta.com",
			AnchorValue: "00U1", NormalizedAnchorValue: "00U1", TrustLevel: "authoritative", LifecycleState: "active",
			SourceKind: pgtype.Text{String: "okta", Valid: true}, SourceName: pgtype.Text{String: "acme.okta.com", Valid: true}, SourceAccountID: pgtype.Int8{Int64: accountA, Valid: true},
		}); err != nil {
			t.Fatalf("UpsertIdentityAnchor(identity A): %v", err)
		}
		duplicateAnchor, err := q.UpsertIdentityAnchor(ctx, UpsertIdentityAnchorParams{
			IdentityID: identityB, AnchorKind: "okta_user_id", Issuer: "okta:acme.okta.com",
			AnchorValue: "00U1", NormalizedAnchorValue: "00U1", TrustLevel: "authoritative", LifecycleState: "active",
		})
		if err != nil || duplicateAnchor.IdentityID != identityA {
			t.Fatalf("UpsertIdentityAnchor(duplicate active anchor) = (owner=%d, %v), want (%d, nil)", duplicateAnchor.IdentityID, err, identityA)
		}
	})
}

func TestUpsertIdentityEmailReportsSemanticChanges(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries) {
		const email = "alice@example.com"
		identityID := insertIdentity(t, ctx, pool, "human", email, "Alice")
		runID := insertSyncRun(t, ctx, pool, "github", "acme")
		accountID := insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "github", SourceName: "acme", ExternalID: "gh-1", Email: email, DisplayName: "Alice", Status: "active", AccountKind: "human", EntityCategory: "user", RawJSON: "{}"})
		p := UpsertIdentityEmailParams{
			IdentityID: identityID, Email: email, NormalizedEmail: email,
			EmailKind: "alias", VerificationState: "observed", LifecycleState: "historical",
		}
		check := func(step string, want bool) {
			t.Helper()
			if changed, err := q.UpsertIdentityEmail(ctx, p); err != nil || changed != want {
				t.Fatalf("%s: changed = %v, err = %v, want (%v, nil)", step, changed, err, want)
			}
		}

		check("historical insert", true)
		p.LifecycleState = "active"
		check("first active row with identical history", true)
		check("replay with null sources", false)
		p.Email = "Alice@example.com"
		check("case change", true)
		p.EmailKind = "login"
		check("kind upgrade", true)
		p.VerificationState = "verified_authoritative"
		check("trust upgrade", true)
		p.IsPrimary = true
		check("primary promotion", true)
		p.SourceKind = pgtype.Text{String: "github", Valid: true}
		check("source kind", true)
		p.SourceName = pgtype.Text{String: "acme", Valid: true}
		check("source name", true)
		p.SourceAccountID = pgtype.Int8{Int64: accountID, Valid: true}
		check("source account", true)

		if _, err := pool.Exec(ctx, `
			UPDATE identity_emails SET last_seen_at = 'epoch', updated_at = 'epoch'
			WHERE identity_id = $1 AND lifecycle_state = 'active'
		`, identityID); err != nil {
			t.Fatal(err)
		}
		p.EmailKind, p.VerificationState, p.IsPrimary = "alias", "observed", false
		p.SourceKind, p.SourceName, p.SourceAccountID = pgtype.Text{}, pgtype.Text{}, pgtype.Int8{}
		check("lower trust and missing provenance", false)
		rows, err := q.ListIdentityEmails(ctx, identityID)
		if err != nil || len(rows) != 2 || rows[1].LifecycleState != "historical" || rows[1].Email != email {
			t.Fatalf("expected active row and retained history, got (%+v, %v)", rows, err)
		}
		active := rows[0]
		if active.LifecycleState != "active" || active.Email != p.Email || active.EmailKind != "login" ||
			active.VerificationState != "verified_authoritative" || !active.IsPrimary ||
			active.SourceKind.String != "github" || active.SourceName.String != "acme" || active.SourceAccountID.Int64 != accountID ||
			active.LastSeenAt.Time.Unix() <= 0 || active.UpdatedAt.Time.Unix() <= 0 {
			t.Fatalf("expected preserved active fields and refreshed timestamps, got %+v", active)
		}
	})
}

func TestIdentityResolutionCandidatesAndEvidenceAreIdempotent(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries) {
		runID := insertSyncRun(t, ctx, pool, "github", "acme")
		accountID := insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "github", SourceName: "acme", ExternalID: "gh-ambiguous", Email: "ambiguous@example.com", DisplayName: "Ambiguous GitHub", Status: "active", AccountKind: "human", EntityCategory: "user", RawJSON: `{"login":"ambiguous"}`})
		candidateIdentityID := insertIdentity(t, ctx, pool, "human", "ambiguous@example.com", "Candidate")
		provisionalIdentityID := insertIdentity(t, ctx, pool, "human", "ambiguous@example.com", "Ambiguous GitHub")

		params := UpsertIdentityMatchCandidateParams{
			AccountID: accountID, CandidateIdentityID: candidateIdentityID,
			ProvisionalIdentityID: pgtype.Int8{Int64: provisionalIdentityID, Valid: true},
			ConfidenceBand:        "conflict", Score: 40, MatchReason: "ambiguous_email",
			AmbiguityKey:    pgtype.Text{String: "email:ambiguous@example.com", Valid: true},
			ResolverVersion: "test-resolver-v1", ResolverFingerprint: "email:ambiguous@example.com:candidate",
		}
		first, err := q.UpsertIdentityMatchCandidate(ctx, params)
		if err != nil {
			t.Fatalf("UpsertIdentityMatchCandidate(first): %v", err)
		}
		second, err := q.UpsertIdentityMatchCandidate(ctx, params)
		if err != nil || first.ID != second.ID {
			t.Fatalf("UpsertIdentityMatchCandidate(second) = (id=%d, %v), want (%d, nil)", second.ID, err, first.ID)
		}

		evidenceParams := UpsertCandidateLinkEvidenceParams{
			AccountID: accountID, CandidateID: first.ID, EvidenceType: "negative_ambiguous_email", EvidenceKey: "email",
			AccountValue: pgtype.Text{String: "ambiguous@example.com", Valid: true}, IdentityValue: pgtype.Text{String: "ambiguous@example.com", Valid: true},
			SourceKind: pgtype.Text{String: "github", Valid: true}, SourceName: pgtype.Text{String: "acme", Valid: true},
			Strength: -50, IsPositive: false, Metadata: []byte(`{"candidate_count":2}`),
		}
		evidence, err := q.UpsertCandidateLinkEvidence(ctx, evidenceParams)
		if err != nil || evidence.CandidateID.Int64 != first.ID {
			t.Fatalf("UpsertCandidateLinkEvidence() = (candidate=%d, %v), want (%d, nil)", evidence.CandidateID.Int64, err, first.ID)
		}

		// Replay the same evidence — should update in place, not insert a new row.
		evidenceParams.Strength = -75
		evidenceParams.Metadata = []byte(`{"candidate_count":3}`)
		replayed, err := q.UpsertCandidateLinkEvidence(ctx, evidenceParams)
		if err != nil || replayed.ID != evidence.ID || replayed.Strength != -75 {
			t.Fatalf("UpsertCandidateLinkEvidence(replay) = (id=%d strength=%d, %v), want (%d/-75, nil)", replayed.ID, replayed.Strength, err, evidence.ID)
		}
		if rows, err := q.ListIdentityLinkEvidenceForCandidateIDs(ctx, []int64{first.ID}); err != nil || len(rows) != 1 {
			t.Fatalf("ListIdentityLinkEvidenceForCandidateIDs() = (len=%d, %v), want (1, nil)", len(rows), err)
		}

		if applied, err := q.RejectIdentityMatchCandidate(ctx, RejectIdentityMatchCandidateParams{
			ID: first.ID, ReviewedBy: pgtype.Text{String: "reviewer@example.com", Valid: true}, ReviewNote: []byte("not this identity"),
		}); err != nil || !applied {
			t.Fatalf("RejectIdentityMatchCandidate() = (%v, %v), want (true, nil)", applied, err)
		}
		rejected, err := q.UpsertIdentityMatchCandidate(ctx, params)
		if err != nil || rejected.ID != first.ID || rejected.Status != "rejected" {
			t.Fatalf("UpsertIdentityMatchCandidate(rejected replay) = (%d/%q, %v), want (%d/rejected, nil)", rejected.ID, rejected.Status, err, first.ID)
		}
		if pendingCount, err := q.CountIdentityMatchCandidatesByFilters(ctx, CountIdentityMatchCandidatesByFiltersParams{Status: "pending"}); err != nil || pendingCount != 0 {
			t.Fatalf("CountIdentityMatchCandidatesByFilters(pending) = (%d, %v), want (0, nil)", pendingCount, err)
		}

		changed := params
		changed.ResolverFingerprint = "email:ambiguous@example.com:candidate:v2"
		changedAgain, err := q.UpsertIdentityMatchCandidate(ctx, changed)
		if err != nil || changedAgain.ID == first.ID || changedAgain.Status != "pending" {
			t.Fatalf("UpsertIdentityMatchCandidate(changed fingerprint) = (%d/%q, %v), want new pending candidate", changedAgain.ID, changedAgain.Status, err)
		}
	})
}

func TestIdentityMergeAndAccountRelationshipTables(t *testing.T) {
	t.Parallel()

	withEntityCategoryTestDatabase(t, func(ctx context.Context, pool *pgxpool.Pool, q *Queries) {
		runID := insertSyncRun(t, ctx, pool, "entra", "tenant-1")
		serviceAccountID := insertAccount(t, ctx, pool, runID, accountSeed{SourceKind: "entra", SourceName: "tenant-1", ExternalID: "spn-1", DisplayName: "Automation Principal", Status: "active", AccountKind: "service", EntityCategory: "service_principal", RawJSON: `{"status":"active"}`})
		sourceIdentityID := insertIdentity(t, ctx, pool, "human", "old@example.com", "Old Identity")
		targetIdentityID := insertIdentity(t, ctx, pool, "human", "owner@example.com", "Owner Identity")

		if _, err := q.UpsertIdentityEmail(ctx, UpsertIdentityEmailParams{
			IdentityID: sourceIdentityID, Email: "old@example.com", NormalizedEmail: "old@example.com",
			EmailKind: "primary", VerificationState: "manual", LifecycleState: "active", IsPrimary: true,
		}); err != nil {
			t.Fatalf("UpsertIdentityEmail(source primary): %v", err)
		}
		if err := q.MoveIdentityEmailsToIdentity(ctx, MoveIdentityEmailsToIdentityParams{
			TargetIdentityID: targetIdentityID, SourceIdentityID: sourceIdentityID,
		}); err != nil {
			t.Fatalf("MoveIdentityEmailsToIdentity(): %v", err)
		}
		movedEmails, err := q.ListIdentityEmails(ctx, targetIdentityID)
		if err != nil || len(movedEmails) != 1 || !movedEmails[0].IsPrimary || movedEmails[0].EmailKind != "primary" {
			t.Fatalf("ListIdentityEmails(target) = (%+v, %v), want source primary preserved on empty target", movedEmails, err)
		}

		if _, err := q.UpsertIdentityAccountLink(ctx, UpsertIdentityAccountLinkParams{
			IdentityID: sourceIdentityID, AccountID: serviceAccountID, LinkReason: "auto_provisional_ambiguous_email", Confidence: 0.5,
		}); err != nil {
			t.Fatalf("UpsertIdentityAccountLink(needs review): %v", err)
		}
		if err := q.MoveIdentityAccountsToIdentity(ctx, MoveIdentityAccountsToIdentityParams{
			TargetIdentityID: targetIdentityID, LinkReason: "manual_merge", SourceIdentityID: sourceIdentityID,
		}); err != nil {
			t.Fatalf("MoveIdentityAccountsToIdentity(): %v", err)
		}
		movedLink, err := q.GetIdentityAccountLinkByAccountID(ctx, serviceAccountID)
		if err != nil || movedLink.IdentityID != targetIdentityID || movedLink.LinkState != "needs_review" || movedLink.LinkReason != "auto_provisional_ambiguous_email" {
			t.Fatalf("GetIdentityAccountLinkByAccountID() = (%+v, %v), want target with needs_review reason preserved", movedLink, err)
		}

		relParams := UpsertAccountIdentityRelationshipParams{
			AccountID: serviceAccountID, IdentityID: targetIdentityID, RelationshipType: "owner",
			SourceKind: pgtype.Text{String: "entra", Valid: true}, SourceName: pgtype.Text{String: "tenant-1", Valid: true},
			Confidence: 70, LifecycleState: "active",
		}
		relationship, err := q.UpsertAccountIdentityRelationship(ctx, relParams)
		if err != nil {
			t.Fatalf("UpsertAccountIdentityRelationship(first): %v", err)
		}
		relParams.Confidence = 95
		updated, err := q.UpsertAccountIdentityRelationship(ctx, relParams)
		if err != nil || updated.ID != relationship.ID || updated.Confidence != 95 {
			t.Fatalf("UpsertAccountIdentityRelationship(second) = (id=%d confidence=%d, %v), want (%d/95, nil)", updated.ID, updated.Confidence, err, relationship.ID)
		}
		if relationships, err := q.ListAccountIdentityRelationships(ctx, ListAccountIdentityRelationshipsParams{
			AccountID: serviceAccountID, LifecycleState: "active",
		}); err != nil || len(relationships) != 1 {
			t.Fatalf("ListAccountIdentityRelationships() = (len=%d, %v), want (1, nil)", len(relationships), err)
		}
	})
}

func assertUniqueViolation(t *testing.T, err error, label string) {
	t.Helper()

	if err == nil {
		t.Fatalf("%s succeeded; want unique violation", label)
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		t.Fatalf("%s err = %v, want unique_violation (23505)", label, err)
	}
}
