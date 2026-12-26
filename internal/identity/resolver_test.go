package identity

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

type resolverStub struct {
	accounts        map[int64]gen.Account
	identities      map[int64]gen.Identity
	linksByAccount  map[int64]gen.IdentityAccount
	accountAnchors  map[int64][]gen.AccountAnchor
	identityAnchors []gen.IdentityAnchor
	identityEmails  map[int64][]gen.IdentityEmail
	candidates      map[string]gen.UpsertIdentityMatchCandidateRow
	evidence        []gen.IdentityLinkEvidence
	mergeRedirects  map[int64]gen.IdentityMergeRedirect
	sources         []gen.IdentitySourceSetting
	nextID          int64
}

func newResolverStub() *resolverStub {
	return &resolverStub{
		accounts:       make(map[int64]gen.Account),
		identities:     make(map[int64]gen.Identity),
		linksByAccount: make(map[int64]gen.IdentityAccount),
		accountAnchors: make(map[int64][]gen.AccountAnchor),
		identityEmails: make(map[int64][]gen.IdentityEmail),
		candidates:     make(map[string]gen.UpsertIdentityMatchCandidateRow),
		mergeRedirects: make(map[int64]gen.IdentityMergeRedirect),
		nextID:         1,
	}
}

func (s *resolverStub) allocID() int64 {
	id := s.nextID
	s.nextID++
	return id
}

func resolverForStub(stub *resolverStub) Resolver {
	kinds, names := stub.configuredSourcePairs()
	return Resolver{Q: stub, ConfiguredSourceKinds: kinds, ConfiguredSourceNames: names}
}

func (s *resolverStub) configuredSourcePairs() ([]string, []string) {
	type pair struct{ kind, name string }
	seen := map[pair]struct{}{}
	var pairs []pair
	for _, a := range s.accounts {
		p := pair{strings.TrimSpace(a.SourceKind), strings.TrimSpace(a.SourceName)}
		if p.kind == "" || p.name == "" {
			continue
		}
		if _, ok := seen[p]; !ok {
			seen[p] = struct{}{}
			pairs = append(pairs, p)
		}
	}
	slices.SortFunc(pairs, func(a, b pair) int {
		if c := cmp.Compare(a.kind, b.kind); c != 0 {
			return c
		}
		return cmp.Compare(a.name, b.name)
	})
	kinds, names := make([]string, len(pairs)), make([]string, len(pairs))
	for i, p := range pairs {
		kinds[i], names[i] = p.kind, p.name
	}
	return kinds, names
}

func sourceInScope(kind, name string, kinds, names []string) bool {
	kind, name = strings.TrimSpace(kind), strings.TrimSpace(name)
	for i := 0; i < len(kinds) && i < len(names); i++ {
		if strings.TrimSpace(kinds[i]) == kind && strings.TrimSpace(names[i]) == name {
			return true
		}
	}
	return false
}

func (s *resolverStub) putIdentity(identity gen.Identity) {
	s.identities[identity.ID] = identity
	if identity.ID >= s.nextID {
		s.nextID = identity.ID + 1
	}
}

func (s *resolverStub) putLink(link gen.IdentityAccount) {
	if strings.TrimSpace(link.LinkState) == "" {
		link.LinkState = linkStateForReason(link.LinkReason)
	}
	s.linksByAccount[link.AccountID] = link
	if link.ID >= s.nextID {
		s.nextID = link.ID + 1
	}
}

func (s *resolverStub) filterAccounts(kinds, names []string, cursor int64, limit int32, match func(gen.Account, gen.IdentityAccount, bool) bool) []gen.Account {
	var rows []gen.Account
	for _, a := range s.accounts {
		if !isActiveAccount(a) || !sourceInScope(a.SourceKind, a.SourceName, kinds, names) || a.ID <= cursor {
			continue
		}
		link, linked := s.linksByAccount[a.ID]
		if match(a, link, linked) {
			rows = append(rows, a)
		}
	}
	slices.SortFunc(rows, func(a, b gen.Account) int { return cmp.Compare(a.ID, b.ID) })
	if limit > 0 && int(limit) < len(rows) {
		rows = rows[:limit]
	}
	return rows
}

func (s *resolverStub) CountAccountsMissingIdentityLinkByConfiguredSources(_ context.Context, p gen.CountAccountsMissingIdentityLinkByConfiguredSourcesParams) (int64, error) {
	return int64(len(s.filterAccounts(p.ConfiguredSourceKinds, p.ConfiguredSourceNames, 0, 0, func(_ gen.Account, _ gen.IdentityAccount, linked bool) bool {
		return !linked
	}))), nil
}

func (s *resolverStub) ListAccountsMissingIdentityLinkPageByConfiguredSources(_ context.Context, p gen.ListAccountsMissingIdentityLinkPageByConfiguredSourcesParams) ([]gen.Account, error) {
	return s.filterAccounts(p.ConfiguredSourceKinds, p.ConfiguredSourceNames, p.CursorAccountID, p.PageLimit, func(_ gen.Account, _ gen.IdentityAccount, linked bool) bool {
		return !linked
	}), nil
}

func (s *resolverStub) ListProvisionalIdentityLinkAccountsPageByConfiguredSources(_ context.Context, p gen.ListProvisionalIdentityLinkAccountsPageByConfiguredSourcesParams) ([]gen.Account, error) {
	return s.filterAccounts(p.ConfiguredSourceKinds, p.ConfiguredSourceNames, p.CursorAccountID, p.PageLimit, func(_ gen.Account, link gen.IdentityAccount, linked bool) bool {
		return linked && isResolverProvisionalReason(link.LinkReason)
	}), nil
}

func (s *resolverStub) authoritativeIdentityIDs(kinds, names []string) map[int64]struct{} {
	authSources := make(map[string]struct{}, len(s.sources))
	for _, src := range s.sources {
		if src.IsAuthoritative && sourceInScope(src.SourceKind, src.SourceName, kinds, names) {
			authSources[SourceKey(src.SourceKind, src.SourceName)] = struct{}{}
		}
	}
	authByIdentity := make(map[int64]struct{})
	for _, link := range s.linksByAccount {
		a, ok := s.accounts[link.AccountID]
		if !ok || !isActiveAccount(a) || !sourceInScope(a.SourceKind, a.SourceName, kinds, names) {
			continue
		}
		if _, ok := authSources[SourceKey(a.SourceKind, a.SourceName)]; ok {
			authByIdentity[link.IdentityID] = struct{}{}
		}
	}
	return authByIdentity
}

func (s *resolverStub) ResolveIdentityByPrimaryEmail(_ context.Context, p gen.ResolveIdentityByPrimaryEmailParams) (gen.ResolveIdentityByPrimaryEmailRow, error) {
	target := NormalizeEmail(p.PrimaryEmail)
	if target == "" {
		return gen.ResolveIdentityByPrimaryEmailRow{}, pgx.ErrNoRows
	}
	authByIdentity := s.authoritativeIdentityIDs(p.ConfiguredSourceKinds, p.ConfiguredSourceNames)

	var candidates []gen.Identity
	anyAuth := false
	for _, id := range s.identities {
		if NormalizeEmail(id.PrimaryEmail) != target || !isConfirmedTestIdentity(id) {
			continue
		}
		candidates = append(candidates, id)
		if _, ok := authByIdentity[id.ID]; ok {
			anyAuth = true
		}
	}
	var topTier []gen.Identity
	for _, id := range candidates {
		_, isAuth := authByIdentity[id.ID]
		if isAuth == anyAuth {
			topTier = append(topTier, id)
		}
	}
	if len(topTier) != 1 {
		return gen.ResolveIdentityByPrimaryEmailRow{}, pgx.ErrNoRows
	}
	return gen.ResolveIdentityByPrimaryEmailRow{IdentityID: topTier[0].ID, LinkReason: linkReasonAutoEmail}, nil
}

func (s *resolverStub) CountIdentitiesByPrimaryEmail(_ context.Context, email string) (int64, error) {
	target := NormalizeEmail(email)
	if target == "" {
		return 0, nil
	}
	var count int64
	for _, id := range s.identities {
		if NormalizeEmail(id.PrimaryEmail) == target && isActiveIdentityState(id.ResolutionState) {
			count++
		}
	}
	return count, nil
}

func (s *resolverStub) ListIdentityCandidatesByPrimaryEmail(_ context.Context, p gen.ListIdentityCandidatesByPrimaryEmailParams) ([]gen.ListIdentityCandidatesByPrimaryEmailRow, error) {
	target := NormalizeEmail(p.PrimaryEmail)
	if target == "" {
		return nil, nil
	}
	authByIdentity := s.authoritativeIdentityIDs(p.ConfiguredSourceKinds, p.ConfiguredSourceNames)
	var rows []gen.ListIdentityCandidatesByPrimaryEmailRow
	for _, id := range s.identities {
		if NormalizeEmail(id.PrimaryEmail) != target || !isActiveIdentityState(id.ResolutionState) {
			continue
		}
		_, isAuth := authByIdentity[id.ID]
		rows = append(rows, gen.ListIdentityCandidatesByPrimaryEmailRow{
			IdentityID: id.ID, IsAuthoritative: isAuth, PrimaryEmail: id.PrimaryEmail,
		})
	}
	slices.SortFunc(rows, func(a, b gen.ListIdentityCandidatesByPrimaryEmailRow) int {
		if a.IsAuthoritative != b.IsAuthoritative {
			if a.IsAuthoritative {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.IdentityID, b.IdentityID)
	})
	return rows, nil
}

func (s *resolverStub) CreateIdentity(_ context.Context, p gen.CreateIdentityParams) (gen.Identity, error) {
	row := gen.Identity{
		ID:              s.allocID(),
		Kind:            cmp.Or(strings.TrimSpace(p.Kind), "unknown"),
		DisplayName:     strings.TrimSpace(p.DisplayName),
		PrimaryEmail:    NormalizeEmail(p.PrimaryEmail),
		ResolutionState: cmp.Or(strings.TrimSpace(p.ResolutionState), "confirmed"),
	}
	row.IdentityKind = cmp.Or(strings.TrimSpace(p.IdentityKind), row.Kind)
	s.identities[row.ID] = row
	return row, nil
}

func (s *resolverStub) UpsertIdentityMatchCandidate(_ context.Context, p gen.UpsertIdentityMatchCandidateParams) (gen.UpsertIdentityMatchCandidateRow, error) {
	key := strings.TrimSpace(p.ResolverFingerprint) + "|" + strings.TrimSpace(p.AmbiguityKey.String)
	row, ok := s.candidates[key]
	if !ok {
		row = gen.UpsertIdentityMatchCandidateRow{
			ID: s.allocID(), AccountID: p.AccountID, CandidateIdentityID: p.CandidateIdentityID,
			Status: "pending", ResolverFingerprint: p.ResolverFingerprint,
		}
	}
	row.ProvisionalIdentityID = p.ProvisionalIdentityID
	row.ConfidenceBand = p.ConfidenceBand
	row.Score = p.Score
	row.MatchReason = p.MatchReason
	row.AmbiguityKey = p.AmbiguityKey
	row.ResolverVersion = p.ResolverVersion
	s.candidates[key] = row
	return row, nil
}

func (s *resolverStub) upsertEvidence(row gen.IdentityLinkEvidence) gen.IdentityLinkEvidence {
	for i, existing := range s.evidence {
		if existing.AccountID != row.AccountID || existing.EvidenceType != row.EvidenceType || existing.EvidenceKey != row.EvidenceKey {
			continue
		}
		sameTarget := (row.CandidateID.Valid && existing.CandidateID == row.CandidateID) ||
			(!row.CandidateID.Valid && !existing.CandidateID.Valid && existing.IdentityID == row.IdentityID)
		if sameTarget {
			row.ID = existing.ID
			s.evidence[i] = row
			return row
		}
	}
	row.ID = s.allocID()
	s.evidence = append(s.evidence, row)
	return row
}

func (s *resolverStub) UpsertCandidateLinkEvidence(_ context.Context, p gen.UpsertCandidateLinkEvidenceParams) (gen.IdentityLinkEvidence, error) {
	return s.upsertEvidence(gen.IdentityLinkEvidence{
		AccountID: p.AccountID, IdentityID: p.IdentityID, CandidateID: pgtype.Int8{Int64: p.CandidateID, Valid: true},
		EvidenceType: p.EvidenceType, EvidenceKey: p.EvidenceKey,
		AccountValue: p.AccountValue, IdentityValue: p.IdentityValue,
		SourceKind: p.SourceKind, SourceName: p.SourceName,
		Strength: p.Strength, IsPositive: p.IsPositive, Metadata: p.Metadata,
	}), nil
}

func (s *resolverStub) UpsertIdentityLinkEvidence(_ context.Context, p gen.UpsertIdentityLinkEvidenceParams) (gen.IdentityLinkEvidence, error) {
	return s.upsertEvidence(gen.IdentityLinkEvidence{
		AccountID: p.AccountID, IdentityID: pgtype.Int8{Int64: p.IdentityID, Valid: true},
		EvidenceType: p.EvidenceType, EvidenceKey: p.EvidenceKey,
		AccountValue: p.AccountValue, IdentityValue: p.IdentityValue,
		SourceKind: p.SourceKind, SourceName: p.SourceName,
		Strength: p.Strength, IsPositive: p.IsPositive, Metadata: p.Metadata,
	}), nil
}

func (s *resolverStub) UpsertIdentityAccountLink(_ context.Context, p gen.UpsertIdentityAccountLinkParams) (gen.IdentityAccount, error) {
	row, exists := s.linksByAccount[p.AccountID]
	if !exists {
		row.ID = s.allocID()
		row.AccountID = p.AccountID
	}
	row.IdentityID = p.IdentityID
	row.LinkReason = p.LinkReason
	row.Confidence = p.Confidence
	row.LinkState = linkStateForReason(p.LinkReason)
	s.linksByAccount[p.AccountID] = row
	return row, nil
}

func linkStateForReason(reason string) string {
	switch strings.ToLower(strings.TrimSpace(reason)) {
	case "manual":
		return "manual_confirmed"
	case linkReasonAutoProvisionalAmbiguousEmail, linkReasonAutoProvisionalAnchorConflict:
		return "needs_review"
	case linkReasonAutoProvisionalIdentity, "seed_orphan":
		return "provisional"
	default:
		return "accepted"
	}
}

func (s *resolverStub) GetIdentityAccountLinkByAccountID(_ context.Context, accountID int64) (gen.IdentityAccount, error) {
	row, ok := s.linksByAccount[accountID]
	if !ok {
		return gen.IdentityAccount{}, pgx.ErrNoRows
	}
	return row, nil
}

func (s *resolverStub) ListIdentityEmails(_ context.Context, identityID int64) ([]gen.IdentityEmail, error) {
	return append([]gen.IdentityEmail(nil), s.identityEmails[identityID]...), nil
}

func (s *resolverStub) UpsertIdentityEmail(_ context.Context, p gen.UpsertIdentityEmailParams) (gen.IdentityEmail, error) {
	normalized := NormalizeEmail(p.NormalizedEmail)
	for i, row := range s.identityEmails[p.IdentityID] {
		if row.NormalizedEmail == normalized && row.LifecycleState == "active" {
			row.Email = p.Email
			row.EmailKind = p.EmailKind
			row.VerificationState = p.VerificationState
			row.IsPrimary = row.IsPrimary || p.IsPrimary
			row.SourceKind, row.SourceName, row.SourceAccountID = p.SourceKind, p.SourceName, p.SourceAccountID
			s.identityEmails[p.IdentityID][i] = row
			return row, nil
		}
	}
	row := gen.IdentityEmail{
		ID: s.allocID(), IdentityID: p.IdentityID, Email: p.Email, NormalizedEmail: normalized,
		EmailKind: p.EmailKind, VerificationState: p.VerificationState,
		LifecycleState: cmp.Or(p.LifecycleState, "active"), IsPrimary: p.IsPrimary,
		SourceKind: p.SourceKind, SourceName: p.SourceName, SourceAccountID: p.SourceAccountID,
	}
	s.identityEmails[p.IdentityID] = append(s.identityEmails[p.IdentityID], row)
	return row, nil
}

func (s *resolverStub) UpsertAccountAnchor(_ context.Context, p gen.UpsertAccountAnchorParams) (gen.AccountAnchor, error) {
	normalized := strings.ToLower(strings.TrimSpace(p.NormalizedAnchorValue))
	for i, row := range s.accountAnchors[p.AccountID] {
		if row.AnchorKind == p.AnchorKind && row.Issuer == p.Issuer && row.NormalizedAnchorValue == normalized {
			row.AnchorValue, row.ExtractionMethod = p.AnchorValue, p.ExtractionMethod
			s.accountAnchors[p.AccountID][i] = row
			return row, nil
		}
	}
	row := gen.AccountAnchor{
		ID: s.allocID(), AccountID: p.AccountID, SourceKind: p.SourceKind, SourceName: p.SourceName,
		AnchorKind: p.AnchorKind, Issuer: p.Issuer, AnchorValue: p.AnchorValue,
		NormalizedAnchorValue: normalized, ExtractionMethod: p.ExtractionMethod,
	}
	s.accountAnchors[p.AccountID] = append(s.accountAnchors[p.AccountID], row)
	return row, nil
}

func (s *resolverStub) UpsertIdentityAnchor(_ context.Context, p gen.UpsertIdentityAnchorParams) (gen.IdentityAnchor, error) {
	normalized := strings.ToLower(strings.TrimSpace(p.NormalizedAnchorValue))
	for i, row := range s.identityAnchors {
		if row.AnchorKind == p.AnchorKind && row.Issuer == p.Issuer && row.NormalizedAnchorValue == normalized && row.LifecycleState == "active" {
			if row.IdentityID != p.IdentityID {
				return row, nil
			}
			row.AnchorValue, row.TrustLevel = p.AnchorValue, p.TrustLevel
			row.SourceKind, row.SourceName, row.SourceAccountID = p.SourceKind, p.SourceName, p.SourceAccountID
			s.identityAnchors[i] = row
			return row, nil
		}
	}
	row := gen.IdentityAnchor{
		ID: s.allocID(), IdentityID: p.IdentityID, AnchorKind: p.AnchorKind, Issuer: p.Issuer,
		AnchorValue: p.AnchorValue, NormalizedAnchorValue: normalized,
		SourceKind: p.SourceKind, SourceName: p.SourceName, SourceAccountID: p.SourceAccountID,
		TrustLevel: p.TrustLevel, LifecycleState: cmp.Or(p.LifecycleState, "active"),
	}
	s.identityAnchors = append(s.identityAnchors, row)
	return row, nil
}

func (s *resolverStub) ListIdentityAnchorMatchesForAccount(_ context.Context, accountID int64) ([]gen.ListIdentityAnchorMatchesForAccountRow, error) {
	var out []gen.ListIdentityAnchorMatchesForAccountRow
	for _, aa := range s.accountAnchors[accountID] {
		for _, ia := range s.identityAnchors {
			if ia.LifecycleState == "active" && aa.AnchorKind == ia.AnchorKind && aa.Issuer == ia.Issuer && aa.NormalizedAnchorValue == ia.NormalizedAnchorValue {
				out = append(out, gen.ListIdentityAnchorMatchesForAccountRow{
					AccountID: accountID, IdentityID: ia.IdentityID, AnchorKind: ia.AnchorKind,
					Issuer: ia.Issuer, NormalizedAnchorValue: ia.NormalizedAnchorValue, TrustLevel: ia.TrustLevel,
				})
			}
		}
	}
	slices.SortFunc(out, func(a, b gen.ListIdentityAnchorMatchesForAccountRow) int {
		if c := cmp.Compare(a.IdentityID, b.IdentityID); c != 0 {
			return c
		}
		return cmp.Compare(a.AnchorKind, b.AnchorKind)
	})
	return out, nil
}

func (s *resolverStub) ListAuthoritativeSourcesByConfiguredSources(_ context.Context, p gen.ListAuthoritativeSourcesByConfiguredSourcesParams) ([]gen.IdentitySourceSetting, error) {
	var out []gen.IdentitySourceSetting
	for _, src := range s.sources {
		if src.IsAuthoritative && sourceInScope(src.SourceKind, src.SourceName, p.ConfiguredSourceKinds, p.ConfiguredSourceNames) {
			out = append(out, src)
		}
	}
	return out, nil
}

func (s *resolverStub) ListIdentityAccountAttributesByConfiguredSources(_ context.Context, p gen.ListIdentityAccountAttributesByConfiguredSourcesParams) ([]gen.ListIdentityAccountAttributesByConfiguredSourcesRow, error) {
	out := make([]gen.ListIdentityAccountAttributesByConfiguredSourcesRow, 0, len(s.linksByAccount))
	for accountID, link := range s.linksByAccount {
		a, ok := s.accounts[accountID]
		if !ok || !isActiveAccount(a) || !sourceInScope(a.SourceKind, a.SourceName, p.ConfiguredSourceKinds, p.ConfiguredSourceNames) {
			continue
		}
		out = append(out, gen.ListIdentityAccountAttributesByConfiguredSourcesRow{
			IdentityID: link.IdentityID, LinkState: link.LinkState, LinkReason: link.LinkReason,
			IdentityKind: s.identities[link.IdentityID].Kind, AccountID: a.ID,
			SourceKind: a.SourceKind, SourceName: a.SourceName, ExternalID: a.ExternalID,
			AccountKind: a.AccountKind, EntityCategory: a.EntityCategory,
			Email: a.Email, DisplayName: a.DisplayName, RawJson: a.RawJson,
		})
	}
	slices.SortFunc(out, func(a, b gen.ListIdentityAccountAttributesByConfiguredSourcesRow) int {
		if c := cmp.Compare(a.IdentityID, b.IdentityID); c != 0 {
			return c
		}
		return cmp.Compare(a.AccountID, b.AccountID)
	})
	return out, nil
}

func (s *resolverStub) UpsertAccountAnchorsBulk(ctx context.Context, p gen.UpsertAccountAnchorsBulkParams) (int64, error) {
	var count int64
	for i := range p.AccountIds {
		if _, err := s.UpsertAccountAnchor(ctx, gen.UpsertAccountAnchorParams{
			AccountID:             p.AccountIds[i],
			SourceKind:            p.SourceKinds[i],
			SourceName:            p.SourceNames[i],
			AnchorKind:            p.AnchorKinds[i],
			Issuer:                p.Issuers[i],
			AnchorValue:           p.AnchorValues[i],
			NormalizedAnchorValue: p.NormalizedAnchorValues[i],
			ExtractionMethod:      p.ExtractionMethods[i],
		}); err != nil {
			return count, err
		}
		count++
	}
	return count, nil
}

func (s *resolverStub) UpsertIdentityAnchorsBulk(ctx context.Context, p gen.UpsertIdentityAnchorsBulkParams) (int64, error) {
	type anchorKey struct{ kind, issuer, norm string }
	type candidate struct {
		idx             int
		identityID      int64
		sourceAccountID int64
	}
	best := make(map[anchorKey]candidate, len(p.IdentityIds))
	for i := range p.IdentityIds {
		key := anchorKey{
			kind:   p.AnchorKinds[i],
			issuer: p.Issuers[i],
			norm:   strings.ToLower(strings.TrimSpace(p.NormalizedAnchorValues[i])),
		}
		cand := candidate{idx: i, identityID: p.IdentityIds[i], sourceAccountID: p.SourceAccountIds[i]}
		prev, ok := best[key]
		if !ok ||
			cand.identityID < prev.identityID ||
			(cand.identityID == prev.identityID && cand.sourceAccountID > prev.sourceAccountID) ||
			(cand.identityID == prev.identityID && cand.sourceAccountID == prev.sourceAccountID && cand.idx > prev.idx) {
			best[key] = cand
		}
	}
	indices := make([]int, 0, len(best))
	for _, cand := range best {
		indices = append(indices, cand.idx)
	}
	slices.Sort(indices)

	var affected int64
	for _, i := range indices {
		sourceKind := strings.TrimSpace(p.SourceKinds[i])
		sourceName := strings.TrimSpace(p.SourceNames[i])
		row, err := s.UpsertIdentityAnchor(ctx, gen.UpsertIdentityAnchorParams{
			IdentityID:            p.IdentityIds[i],
			AnchorKind:            p.AnchorKinds[i],
			Issuer:                p.Issuers[i],
			AnchorValue:           p.AnchorValues[i],
			NormalizedAnchorValue: p.NormalizedAnchorValues[i],
			SourceKind:            pgtype.Text{String: sourceKind, Valid: sourceKind != ""},
			SourceName:            pgtype.Text{String: sourceName, Valid: sourceName != ""},
			SourceAccountID:       pgtype.Int8{Int64: p.SourceAccountIds[i], Valid: p.SourceAccountIds[i] > 0},
			TrustLevel:            cmp.Or(strings.TrimSpace(p.TrustLevels[i]), "source_observed"),
			LifecycleState:        cmp.Or(strings.TrimSpace(p.LifecycleStates[i]), "active"),
		})
		if err != nil {
			return affected, err
		}
		if row.IdentityID == p.IdentityIds[i] {
			affected++
		}
	}
	return affected, nil
}

func (s *resolverStub) ListIdentityAccountAttributesLightByConfiguredSources(ctx context.Context, p gen.ListIdentityAccountAttributesLightByConfiguredSourcesParams) ([]gen.ListIdentityAccountAttributesLightByConfiguredSourcesRow, error) {
	full, err := s.ListIdentityAccountAttributesByConfiguredSources(ctx, gen.ListIdentityAccountAttributesByConfiguredSourcesParams(p))
	if err != nil {
		return nil, err
	}
	out := make([]gen.ListIdentityAccountAttributesLightByConfiguredSourcesRow, len(full))
	for i, row := range full {
		out[i] = gen.ListIdentityAccountAttributesLightByConfiguredSourcesRow{
			IdentityID:     row.IdentityID,
			LinkState:      row.LinkState,
			LinkReason:     row.LinkReason,
			IdentityKind:   row.IdentityKind,
			AccountID:      row.AccountID,
			SourceKind:     row.SourceKind,
			SourceName:     row.SourceName,
			ExternalID:     row.ExternalID,
			AccountKind:    row.AccountKind,
			EntityCategory: row.EntityCategory,
			Email:          row.Email,
			DisplayName:    row.DisplayName,
		}
	}
	return out, nil
}

func (s *resolverStub) UpdateIdentityAttributesBulk(_ context.Context, p gen.UpdateIdentityAttributesBulkParams) (int64, error) {
	var affected int64
	for i, id := range p.Ids {
		row, ok := s.identities[id]
		if !ok {
			continue
		}
		updated := row
		if v := strings.TrimSpace(p.DisplayNames[i]); v != "" {
			updated.DisplayName = v
		}
		if v := NormalizeEmail(p.PrimaryEmails[i]); v != "" {
			updated.PrimaryEmail = v
		}
		if v := strings.TrimSpace(p.Kinds[i]); v != "" {
			updated.Kind = v
		}
		if updated.DisplayName != row.DisplayName || updated.PrimaryEmail != row.PrimaryEmail || updated.Kind != row.Kind {
			s.identities[id] = updated
			affected++
		}
	}
	return affected, nil
}

func (s *resolverStub) CountActiveAccountsForIdentity(_ context.Context, identityID int64) (int64, error) {
	var count int64
	for accountID, link := range s.linksByAccount {
		if link.IdentityID == identityID {
			if a, ok := s.accounts[accountID]; ok && isActiveAccount(a) {
				count++
			}
		}
	}
	return count, nil
}

func (s *resolverStub) GetIdentityForIdentityResolution(_ context.Context, identityID int64) (gen.Identity, error) {
	row, ok := s.identities[identityID]
	if !ok {
		return gen.Identity{}, pgx.ErrNoRows
	}
	return row, nil
}

func (s *resolverStub) CreateIdentityMergeEvent(_ context.Context, p gen.CreateIdentityMergeEventParams) (gen.IdentityMergeEvent, error) {
	return gen.IdentityMergeEvent{ID: s.allocID(), SourceIdentityID: p.SourceIdentityID, TargetIdentityID: p.TargetIdentityID, Status: p.Status}, nil
}

func (s *resolverStub) MoveIdentityAccountsToIdentity(context.Context, gen.MoveIdentityAccountsToIdentityParams) error {
	return nil
}

func (s *resolverStub) MoveIdentityEmailsToIdentity(context.Context, gen.MoveIdentityEmailsToIdentityParams) error {
	return nil
}

func (s *resolverStub) MoveIdentityAnchorsToIdentity(context.Context, gen.MoveIdentityAnchorsToIdentityParams) error {
	return nil
}

func (s *resolverStub) MoveAccountIdentityRelationshipsToIdentity(context.Context, gen.MoveAccountIdentityRelationshipsToIdentityParams) error {
	return nil
}

func (s *resolverStub) RetireRemainingAccountIdentityRelationships(context.Context, gen.RetireRemainingAccountIdentityRelationshipsParams) error {
	return nil
}

func (s *resolverStub) MarkIdentityMerged(_ context.Context, sourceIdentityID int64) error {
	if row, ok := s.identities[sourceIdentityID]; ok {
		row.ResolutionState = "merged"
		s.identities[sourceIdentityID] = row
	}
	return nil
}

func (s *resolverStub) IdentityMergeWouldCreateCycle(context.Context, gen.IdentityMergeWouldCreateCycleParams) (bool, error) {
	return false, nil
}

func (s *resolverStub) UpsertIdentityMergeRedirect(_ context.Context, p gen.UpsertIdentityMergeRedirectParams) (gen.IdentityMergeRedirect, error) {
	row := gen.IdentityMergeRedirect{SourceIdentityID: p.SourceIdentityID, TargetIdentityID: p.TargetIdentityID, MergeEventID: p.MergeEventID}
	s.mergeRedirects[p.SourceIdentityID] = row
	return row, nil
}

func (s *resolverStub) MarkIdentityMergeEventApplied(_ context.Context, id int64) (gen.IdentityMergeEvent, error) {
	return gen.IdentityMergeEvent{ID: id, Status: "applied"}, nil
}

func isActiveAccount(a gen.Account) bool {
	return !a.ExpiredAt.Valid && a.LastObservedRunID.Valid
}

func isConfirmedTestIdentity(id gen.Identity) bool {
	state := strings.TrimSpace(id.ResolutionState)
	return state == "" || state == "confirmed"
}

func isActiveIdentityState(state string) bool {
	state = strings.TrimSpace(state)
	return state != "merged" && state != "disabled"
}

func makeActiveAccount(id int64, sourceKind, sourceName, email, displayName string) gen.Account {
	return gen.Account{
		ID: id, SourceKind: sourceKind, SourceName: sourceName,
		ExternalID:  strings.ToLower(strings.TrimSpace(displayName)),
		AccountKind: "unknown", EntityCategory: "user",
		Email: email, DisplayName: displayName,
		LastObservedRunID: pgtype.Int8{Int64: 1, Valid: true},
	}
}

func TestResolverPersistIdentityEmailReportsOnlySemanticChanges(t *testing.T) {
	t.Parallel()

	stub := newResolverStub()
	resolver := resolverForStub(stub)
	account := makeActiveAccount(10, "github", "acme", "alice@example.com", "Alice")

	if updated, err := resolver.persistIdentityEmailForAccountWithHint(context.Background(), 1, account, "observed", false); err != nil || !updated {
		t.Fatalf("persistIdentityEmailForAccountWithHint(insert) = (%v, %v), want (true, nil)", updated, err)
	}
	if updated, err := resolver.persistIdentityEmailForAccountWithHint(context.Background(), 1, account, "observed", false); err != nil || updated {
		t.Fatalf("persistIdentityEmailForAccountWithHint(no-op) = (%v, %v), want (false, nil)", updated, err)
	}
	if updated, err := resolver.persistIdentityEmailForAccountWithHint(context.Background(), 1, account, "verified_authoritative", false); err != nil || !updated {
		t.Fatalf("persistIdentityEmailForAccountWithHint(trust upgrade) = (%v, %v), want (true, nil)", updated, err)
	}
}

func TestResolverResolveExactEmailLink(t *testing.T) {
	t.Parallel()

	stub := newResolverStub()
	stub.putIdentity(gen.Identity{ID: 1, PrimaryEmail: "alice@example.com", DisplayName: "Alice"})
	stub.accounts[10] = makeActiveAccount(10, "github", "acme", "ALICE@example.com", "Alice GH")

	stats, err := resolverForStub(stub).Resolve(context.Background())
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if stats.EmailMatchedLinks != 1 || stats.ProvisionalIdentities != 0 || stats.UpdatedIdentityEmails != 1 {
		t.Fatalf("stats = %+v, want EmailMatchedLinks=1 ProvisionalIdentities=0 UpdatedIdentityEmails=1", stats)
	}

	link, ok := stub.linksByAccount[10]
	if !ok || link.IdentityID != 1 || link.LinkReason != linkReasonAutoEmail {
		t.Fatalf("link = (%+v, ok=%v), want identity 1 with %q", link, ok, linkReasonAutoEmail)
	}
	if got := stub.identityEmails[1]; len(got) != 1 || got[0].NormalizedEmail != "alice@example.com" {
		t.Fatalf("identity emails = %+v, want observed alice@example.com", got)
	}
}

func TestResolverResolveSkipsEmailMatchedAnchorForNonHumanAccountKinds(t *testing.T) {
	t.Parallel()

	stub := newResolverStub()
	stub.putIdentity(gen.Identity{ID: 1, PrimaryEmail: "svc@example.com", DisplayName: "Human Owner"})

	account := makeActiveAccount(20, "github", "acme", "svc@example.com", "CI Service Account")
	account.AccountKind = "service"
	stub.accounts[20] = account

	stats, err := resolverForStub(stub).Resolve(context.Background())
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if stats.ProvisionalIdentities != 1 {
		t.Fatalf("ProvisionalIdentities = %d, want 1", stats.ProvisionalIdentities)
	}

	link := stub.linksByAccount[20]
	if link.IdentityID == 1 {
		t.Fatalf("expected non-human account not to anchor by email match")
	}
	if link.LinkReason != linkReasonAutoProvisionalIdentity {
		t.Fatalf("link reason = %q, want %q", link.LinkReason, linkReasonAutoProvisionalIdentity)
	}
	if got := stub.identities[link.IdentityID].Kind; got != "service" {
		t.Fatalf("identity kind = %q, want service", got)
	}
}

func TestResolverResolveAuthoritativeAccountUsesExistingIdentity(t *testing.T) {
	t.Parallel()

	stub := newResolverStub()
	stub.sources = []gen.IdentitySourceSetting{{SourceKind: "okta", SourceName: "example.okta.com", IsAuthoritative: true}}
	stub.putIdentity(gen.Identity{ID: 1, PrimaryEmail: "person@example.com", DisplayName: "Person"})
	stub.accounts[11] = makeActiveAccount(11, "github", "acme", "person@example.com", "Person GH")
	stub.putLink(gen.IdentityAccount{ID: 1, IdentityID: 1, AccountID: 11, LinkReason: "seed_orphan", Confidence: 1})
	stub.accounts[20] = makeActiveAccount(20, "okta", "example.okta.com", "person@example.com", "Person Okta")

	stats, err := resolverForStub(stub).Resolve(context.Background())
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if stats.ProvisionalIdentities != 0 || stub.linksByAccount[20].IdentityID != 1 {
		t.Fatalf("ProvisionalIdentities=%d link=%+v, want 0 and identity 1", stats.ProvisionalIdentities, stub.linksByAccount[20])
	}
}

func TestResolverResolveManualLinkIsNotOverridden(t *testing.T) {
	t.Parallel()

	stub := newResolverStub()
	stub.putIdentity(gen.Identity{ID: 7, PrimaryEmail: "manual@example.com"})
	account := makeActiveAccount(55, "github", "acme", "manual@example.com", "Manual")
	stub.accounts[account.ID] = account
	stub.putLink(gen.IdentityAccount{ID: 9, IdentityID: 7, AccountID: account.ID, LinkReason: "manual", Confidence: 1})

	anchors := extractAccountAnchors(account.SourceKind, account.SourceName, account.ExternalID, account.AccountKind, account.EntityCategory, account.RawJson)
	identityID, reason, created, _, err := resolverForStub(stub).resolveIdentityIDForAccountWithAnchors(context.Background(), account, anchors)
	if err != nil || identityID != 7 || reason != "manual" || created {
		t.Fatalf("resolveIdentityIDForAccountWithAnchors() = (%d, %q, %v, %v), want (7, manual, false, nil)", identityID, reason, created, err)
	}
}

func TestResolverResolveEmptyEmailCreatesUniqueIdentities(t *testing.T) {
	t.Parallel()

	stub := newResolverStub()
	stub.accounts[1] = makeActiveAccount(1, "github", "acme", "", "Bot A")
	stub.accounts[2] = makeActiveAccount(2, "datadog", "datadoghq.com", " ", "Bot B")

	stats, err := resolverForStub(stub).Resolve(context.Background())
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	if stats.ProvisionalIdentities != 2 {
		t.Fatalf("ProvisionalIdentities = %d, want 2", stats.ProvisionalIdentities)
	}
	if stub.linksByAccount[1].IdentityID == stub.linksByAccount[2].IdentityID {
		t.Fatalf("accounts linked to same identity %d, want different identities", stub.linksByAccount[1].IdentityID)
	}
}

func TestResolverResolveDuplicateEmailRequiresUnambiguousWinner(t *testing.T) {
	t.Parallel()

	t.Run("authoritative preferred", func(t *testing.T) {
		stub := newResolverStub()
		stub.sources = []gen.IdentitySourceSetting{{SourceKind: "okta", SourceName: "example.okta.com", IsAuthoritative: true}}
		stub.putIdentity(gen.Identity{ID: 1, PrimaryEmail: "team@example.com"})
		stub.putIdentity(gen.Identity{ID: 2, PrimaryEmail: "team@example.com"})
		stub.accounts[100] = makeActiveAccount(100, "okta", "example.okta.com", "team@example.com", "Authoritative")
		stub.putLink(gen.IdentityAccount{ID: 1, IdentityID: 2, AccountID: 100, LinkReason: "seed_migration", Confidence: 1})
		stub.accounts[200] = makeActiveAccount(200, "github", "acme", "team@example.com", "GitHub")

		if _, err := resolverForStub(stub).Resolve(context.Background()); err != nil {
			t.Fatalf("Resolve() error = %v", err)
		}
		if got := stub.linksByAccount[200].IdentityID; got != 2 {
			t.Fatalf("identity = %d, want authoritative identity 2", got)
		}
	})

	t.Run("ambiguous when no authoritative winner", func(t *testing.T) {
		stub := newResolverStub()
		stub.putIdentity(gen.Identity{ID: 2, PrimaryEmail: "team@example.com"})
		stub.putIdentity(gen.Identity{ID: 5, PrimaryEmail: "team@example.com"})
		stub.accounts[201] = makeActiveAccount(201, "github", "acme", "team@example.com", "GitHub")

		stats, err := resolverForStub(stub).Resolve(context.Background())
		if err != nil {
			t.Fatalf("Resolve() error = %v", err)
		}
		if stats.ProvisionalIdentities != 1 || len(stub.identities) != 3 {
			t.Fatalf("ProvisionalIdentities=%d identities=%d, want 1 and 3", stats.ProvisionalIdentities, len(stub.identities))
		}
		link := stub.linksByAccount[201]
		if link.IdentityID == 2 || link.IdentityID == 5 || link.LinkReason != linkReasonAutoProvisionalAmbiguousEmail || link.LinkState != "needs_review" {
			t.Fatalf("unexpected ambiguous link = %+v", link)
		}
		if len(stub.candidates) != 2 || len(stub.evidence) != 2 {
			t.Fatalf("candidates=%d evidence=%d, want 2/2", len(stub.candidates), len(stub.evidence))
		}
		for _, c := range stub.candidates {
			if !c.ProvisionalIdentityID.Valid || c.ProvisionalIdentityID.Int64 != link.IdentityID || c.MatchReason != "ambiguous_primary_email" {
				t.Fatalf("unexpected candidate = %+v", c)
			}
		}
	})
}

func TestResolverResolveExactAnchorWinsOverEmail(t *testing.T) {
	t.Parallel()

	stub := newResolverStub()
	stub.putIdentity(gen.Identity{ID: 1, PrimaryEmail: "owner@example.com", DisplayName: "Email Candidate"})
	stub.putIdentity(gen.Identity{ID: 2, PrimaryEmail: "other@example.com", DisplayName: "Anchor Candidate"})
	stub.identityAnchors = append(stub.identityAnchors, gen.IdentityAnchor{
		ID: 1, IdentityID: 2, AnchorKind: "okta_user_id", Issuer: "okta:example.okta.com",
		AnchorValue: "00u-anchor", NormalizedAnchorValue: "00u-anchor", TrustLevel: "authoritative", LifecycleState: "active",
	})
	account := makeActiveAccount(301, "github", "acme", "owner@example.com", "GitHub User")
	account.RawJson = []byte(`{"okta_user_id":"00u-anchor","okta_source_name":"example.okta.com"}`)
	stub.accounts[301] = account

	stats, err := resolverForStub(stub).Resolve(context.Background())
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	link := stub.linksByAccount[301]
	if link.IdentityID != 2 || link.LinkReason != linkReasonAutoAnchor {
		t.Fatalf("link = %+v, want identity 2 with %q", link, linkReasonAutoAnchor)
	}
	if stats.AnchorMatchedLinks != 1 || stats.EmailMatchedLinks != 0 {
		t.Fatalf("anchor/email stats = %d/%d, want 1/0", stats.AnchorMatchedLinks, stats.EmailMatchedLinks)
	}
	if len(stub.evidence) != 1 || stub.evidence[0].EvidenceType != "anchor_exact" {
		t.Fatalf("evidence = %+v, want one anchor_exact row", stub.evidence)
	}
}

func TestResolverResolveAnchorConflictCreatesReviewCandidates(t *testing.T) {
	t.Parallel()

	stub := newResolverStub()
	stub.putIdentity(gen.Identity{ID: 1, PrimaryEmail: "okta@example.com"})
	stub.putIdentity(gen.Identity{ID: 2, PrimaryEmail: "entra@example.com"})
	stub.identityAnchors = append(stub.identityAnchors,
		gen.IdentityAnchor{ID: 1, IdentityID: 1, AnchorKind: "okta_user_id", Issuer: "okta:example.okta.com", AnchorValue: "00u-conflict", NormalizedAnchorValue: "00u-conflict", TrustLevel: "authoritative", LifecycleState: "active"},
		gen.IdentityAnchor{ID: 2, IdentityID: 2, AnchorKind: "entra_object_id", Issuer: "entra:tenant-1", AnchorValue: "user-conflict", NormalizedAnchorValue: "user-conflict", TrustLevel: "authoritative", LifecycleState: "active"},
	)
	account := makeActiveAccount(302, "github", "acme", "", "Conflicting GitHub User")
	account.RawJson = []byte(`{"okta_user_id":"00u-conflict","okta_source_name":"example.okta.com","entra_object_id":"user-conflict","entra_tenant_id":"tenant-1"}`)
	stub.accounts[302] = account

	stats, err := resolverForStub(stub).Resolve(context.Background())
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	link := stub.linksByAccount[302]
	if link.IdentityID == 1 || link.IdentityID == 2 || link.LinkReason != linkReasonAutoProvisionalAnchorConflict || link.LinkState != "needs_review" {
		t.Fatalf("unexpected conflicting-anchor link = %+v", link)
	}
	if stats.ProvisionalIdentities != 1 || len(stub.candidates) != 2 || len(stub.evidence) != 2 {
		t.Fatalf("provisional=%d candidates=%d evidence=%d, want 1/2/2", stats.ProvisionalIdentities, len(stub.candidates), len(stub.evidence))
	}
	for _, ev := range stub.evidence {
		if ev.EvidenceType != "negative_conflicting_anchor" {
			t.Fatalf("evidence type = %q, want negative_conflicting_anchor", ev.EvidenceType)
		}
	}
}

func TestAnchorMatchEvidenceKeyChangesWhenEvidenceChanges(t *testing.T) {
	first := []gen.ListIdentityAnchorMatchesForAccountRow{{
		IdentityID: 1, AnchorKind: "okta_user_id", Issuer: "okta:example", NormalizedAnchorValue: "00u-one", TrustLevel: "authoritative",
	}}
	second := []gen.ListIdentityAnchorMatchesForAccountRow{{
		IdentityID: 1, AnchorKind: "okta_user_id", Issuer: "okta:example", NormalizedAnchorValue: "00u-two", TrustLevel: "authoritative",
	}}
	if anchorMatchEvidenceKey(first) == anchorMatchEvidenceKey(second) {
		t.Fatalf("anchor evidence key did not change when anchor value changed")
	}
}

func TestResolverRefreshAttributesIgnoresRetiredAuthoritativeSource(t *testing.T) {
	t.Parallel()

	stub := newResolverStub()
	stub.sources = []gen.IdentitySourceSetting{
		{SourceKind: "okta", SourceName: "retired.okta.com", IsAuthoritative: true},
	}
	stub.putIdentity(gen.Identity{ID: 1, Kind: "unknown", PrimaryEmail: "old@example.com", DisplayName: "Old Name"})
	stub.accounts[10] = makeActiveAccount(10, "okta", "retired.okta.com", "old@example.com", "Retired Okta")
	stub.putLink(gen.IdentityAccount{ID: 1, IdentityID: 1, AccountID: 10, LinkReason: "seed_migration", Confidence: 1})
	stub.accounts[20] = makeActiveAccount(20, "github", "acme", "current@example.com", "Current GitHub")
	stub.putLink(gen.IdentityAccount{ID: 2, IdentityID: 1, AccountID: 20, LinkReason: "seed_migration", Confidence: 1})

	resolver := Resolver{
		Q:                     stub,
		ConfiguredSourceKinds: []string{"github"},
		ConfiguredSourceNames: []string{"acme"},
	}
	if _, err := resolver.Resolve(context.Background()); err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}

	identity := stub.identities[1]
	if identity.PrimaryEmail != "current@example.com" || identity.DisplayName != "Current GitHub" {
		t.Fatalf("refreshed identity = (%q, %q), want (current@example.com, Current GitHub)", identity.PrimaryEmail, identity.DisplayName)
	}
}

func TestResolverBackfillsAuthoritativeAnchorsBeforeResolvingMissingAccounts(t *testing.T) {
	t.Parallel()

	stub := newResolverStub()
	stub.sources = []gen.IdentitySourceSetting{{SourceKind: "okta", SourceName: "example.okta.com", IsAuthoritative: true}}
	stub.putIdentity(gen.Identity{ID: 7, PrimaryEmail: "person@example.com", DisplayName: "Person"})
	oktaAccount := makeActiveAccount(401, "okta", "example.okta.com", "person@example.com", "Okta Person")
	oktaAccount.ExternalID = "00u-backfill"
	oktaAccount.RawJson = []byte(`{"id":"00u-backfill"}`)
	stub.accounts[401] = oktaAccount
	stub.putLink(gen.IdentityAccount{ID: 1, IdentityID: 7, AccountID: 401, LinkReason: "seed_migration", Confidence: 1})

	githubAccount := makeActiveAccount(402, "github", "acme", "", "GitHub Person")
	githubAccount.RawJson = []byte(`{"okta_user_id":"00u-backfill","okta_source_name":"example.okta.com"}`)
	stub.accounts[402] = githubAccount

	resolver := Resolver{
		Q:                     stub,
		ConfiguredSourceKinds: []string{"okta", "github"},
		ConfiguredSourceNames: []string{"example.okta.com", "acme"},
	}
	stats, err := resolver.Resolve(context.Background())
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	link := stub.linksByAccount[402]
	if link.IdentityID != 7 || link.LinkReason != linkReasonAutoAnchor || stats.UpdatedIdentityAnchors == 0 {
		t.Fatalf("link=%+v UpdatedIdentityAnchors=%d, want identity 7, %q, >0", link, stats.UpdatedIdentityAnchors, linkReasonAutoAnchor)
	}
}

func TestResolverUpgradesExistingProvisionalLinkWithExactAnchor(t *testing.T) {
	t.Parallel()

	stub := newResolverStub()
	stub.putIdentity(gen.Identity{ID: 8, PrimaryEmail: "temporary@example.com", DisplayName: "Temporary", ResolutionState: "provisional"})
	stub.putIdentity(gen.Identity{ID: 9, PrimaryEmail: "anchored@example.com", DisplayName: "Anchored"})
	stub.identityAnchors = append(stub.identityAnchors, gen.IdentityAnchor{
		ID: 1, IdentityID: 9, AnchorKind: "okta_user_id", Issuer: "okta:example.okta.com",
		AnchorValue: "00u-upgrade", NormalizedAnchorValue: "00u-upgrade", TrustLevel: "authoritative", LifecycleState: "active",
	})
	account := makeActiveAccount(501, "github", "acme", "", "GitHub Existing")
	account.RawJson = []byte(`{"okta_user_id":"00u-upgrade","okta_source_name":"example.okta.com"}`)
	stub.accounts[501] = account
	stub.putLink(gen.IdentityAccount{ID: 1, IdentityID: 8, AccountID: 501, LinkReason: linkReasonAutoProvisionalAmbiguousEmail, LinkState: "needs_review", Confidence: 1})

	stats, err := resolverForStub(stub).Resolve(context.Background())
	if err != nil {
		t.Fatalf("Resolve() error = %v", err)
	}
	link := stub.linksByAccount[501]
	if link.IdentityID != 9 || link.LinkReason != linkReasonAutoAnchor || link.LinkState != "accepted" {
		t.Fatalf("upgraded link = %+v, want identity 9 / %q / accepted", link, linkReasonAutoAnchor)
	}
	if stats.UpgradedProvisionalLinks != 1 || stats.AnchorMatchedLinks != 1 {
		t.Fatalf("upgrade/anchor stats = %d/%d, want 1/1", stats.UpgradedProvisionalLinks, stats.AnchorMatchedLinks)
	}
	if stub.identities[8].ResolutionState != "merged" || stub.mergeRedirects[8].TargetIdentityID != 9 {
		t.Fatalf("provisional state=%q redirect=%+v, want merged -> 9", stub.identities[8].ResolutionState, stub.mergeRedirects[8])
	}
	if len(stub.evidence) != 1 || stub.evidence[0].EvidenceType != "anchor_exact" {
		t.Fatalf("evidence = %+v, want one anchor_exact row", stub.evidence)
	}
}

func TestChooseIdentityKind(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		candidates []gen.ListIdentityAccountAttributesByConfiguredSourcesRow
		want       string
	}{
		{
			name:       "empty",
			candidates: nil,
			want:       "unknown",
		},
		{
			name:       "heuristic human from email",
			candidates: []gen.ListIdentityAccountAttributesByConfiguredSourcesRow{{SourceKind: "okta", Email: "alice@example.com", DisplayName: "Alice Admin", AccountKind: "unknown"}},
			want:       "human",
		},
		{
			name:       "heuristic bot",
			candidates: []gen.ListIdentityAccountAttributesByConfiguredSourcesRow{{SourceKind: "github", DisplayName: "Dependabot", AccountKind: "unknown"}},
			want:       "bot",
		},
		{
			name:       "heuristic service",
			candidates: []gen.ListIdentityAccountAttributesByConfiguredSourcesRow{{SourceKind: "entra", DisplayName: "Build Service Account", AccountKind: "unknown"}},
			want:       "service",
		},
		{
			name: "account kind precedence",
			candidates: []gen.ListIdentityAccountAttributesByConfiguredSourcesRow{
				{SourceKind: "okta", Email: "person@example.com", DisplayName: "Person", AccountKind: "human"},
				{SourceKind: "entra", DisplayName: "Service Principal", AccountKind: "service"},
				{SourceKind: "github", DisplayName: "Dependabot", AccountKind: "bot"},
			},
			want: "bot",
		},
		{
			name:       "known account kind disables heuristic override",
			candidates: []gen.ListIdentityAccountAttributesByConfiguredSourcesRow{{SourceKind: "github", DisplayName: "Dependabot", AccountKind: "human"}},
			want:       "human",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := chooseIdentityKind(tc.candidates); got != tc.want {
				t.Fatalf("chooseIdentityKind() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestMarshalAnchorEvidenceMetadataProducesValidJSONForControlChars(t *testing.T) {
	t.Parallel()

	raw, err := marshalAnchorEvidenceMetadata("okta:evil\x07\x0b\x00\x1f\"\\issuer", "authoritative")
	if err != nil {
		t.Fatalf("marshalAnchorEvidenceMetadata() err = %v", err)
	}
	if !json.Valid(raw) {
		t.Fatalf("invalid JSON produced: %q", string(raw))
	}
	var decoded map[string]string
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("json.Unmarshal() err = %v", err)
	}
	if decoded["issuer"] != "okta:evil\x07\x0b\x00\x1f\"\\issuer" || decoded["trust_level"] != "authoritative" {
		t.Fatalf("decoded = %#v", decoded)
	}
}
