package querystate

import (
	"math"
	"net/url"
	"testing"
)

func TestCanonicalSourceSelection(t *testing.T) {
	sources := []SourceSelection{
		{Kind: "github", Name: "acme"},
		{Kind: "okta", Name: "acme.okta.com"},
		{Kind: "entra", Name: "tenant-1"},
	}

	cases := []struct {
		name   string
		values url.Values
		want   SourceSelection
	}{
		{
			name:   "infers unique kind from source name",
			values: url.Values{"source_name": {"tenant-1"}},
			want:   SourceSelection{Kind: "entra"},
		},
		{
			name:   "preserves known source kind",
			values: url.Values{"source_kind": {"github"}},
			want:   SourceSelection{Kind: "github"},
		},
		{
			name:   "drops unknown selection back to all configured",
			values: url.Values{"source_kind": {"missing"}, "source_name": {"ghost"}},
			want:   SourceSelection{},
		},
		{
			name:   "empty selection stays all configured",
			values: url.Values{},
			want:   SourceSelection{},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := canonicalSourceSelection(tc.values, sources); got != tc.want {
				t.Fatalf("canonicalSourceSelection() = %#v, want %#v", got, tc.want)
			}
		})
	}
}

func TestParseIdentitiesQuery(t *testing.T) {
	sources := []SourceSelection{
		{Kind: "github", Name: "acme"},
		{Kind: "okta", Name: "acme"},
		{Kind: "entra", Name: "tenant-1"},
	}

	sourceCases := []struct {
		name   string
		values url.Values
		want   SourceSelection
	}{
		{"infers unique kind from source name", url.Values{"source_name": {"tenant-1"}}, SourceSelection{Kind: "entra", Name: "tenant-1"}},
		{"keeps ambiguous source name without kind", url.Values{"source_name": {"acme"}}, SourceSelection{Name: "acme"}},
		{"drops unknown selection", url.Values{"source_kind": {"missing"}, "source_name": {"ghost"}}, SourceSelection{}},
	}
	for _, tc := range sourceCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ParseIdentitiesQuery(tc.values, sources).Source; got != tc.want {
				t.Fatalf("source = %#v, want %#v", got, tc.want)
			}
		})
	}

	t.Run("normalizes booleans sort defaults and encodes stable href", func(t *testing.T) {
		query := ParseIdentitiesQuery(url.Values{
			"q":          {" alice "},
			"privileged": {"true"},
			"row_state":  {"action_required"},
			"sort_by":    {"identity"},
			"page":       {"0"},
		}, sources)
		if query.Q != "alice" || !query.PrivilegedOnly || query.RowState != "action_required" || query.SortDir != "desc" || query.Page != 1 {
			t.Fatalf("query = %#v", query)
		}

		href := ParseIdentitiesQuery(url.Values{
			"source_name":    {"tenant-1"},
			"q":              {"alice"},
			"activity_state": {"recent"},
			"page":           {"1"},
		}, sources).Href()
		want := "/identities?activity_state=recent&q=alice&source_kind=entra&source_name=tenant-1"
		if href != want {
			t.Fatalf("href = %q, want %q", href, want)
		}
	})
}

func TestResourceAccessQuery(t *testing.T) {
	query := ParseResourceAccessQuery("/resources/github/acme/repository/api", url.Values{
		"q":             {"", " alice "},
		"permission":    {"ADMIN"},
		"kind":          {"repository_permission"},
		"link":          {"needs_anchor"},
		"identity_kind": {"HUMAN"},
		"sort_by":       {"account"},
		"page":          {"2"},
	})

	if query.Q != "alice" || query.Link != "unlinked" || query.IdentityKind != "human" || query.SortDir != "asc" || query.Page != 2 {
		t.Fatalf("query = %#v", query)
	}
	want := "/resources/github/acme/repository/api?identity_kind=human&kind=repository_permission&link=unlinked&page=2&permission=ADMIN&q=alice&sort_by=account"
	if query.Href() != want {
		t.Fatalf("href = %q, want %q", query.Href(), want)
	}
	if got := query.WithPage(0); got.Page != 1 {
		t.Fatalf("WithPage(0) = %#v", got)
	}
	if query.FilterCount() != 4 {
		t.Fatalf("FilterCount() = %d", query.FilterCount())
	}
	if got := query.WithSort("permission", "desc"); got.SortBy != "permission" || got.SortDir != "desc" || got.Page != 1 {
		t.Fatalf("WithSort() = %#v", got)
	}
}

func TestNormalizeDiscoveryReviewDisposition(t *testing.T) {
	t.Parallel()

	cases := []struct {
		in   string
		want string
	}{
		{"", ""},
		{" unreviewed ", "unreviewed"},
		{"under_review", "under_review"},
		{"under review", "under_review"},
		{"UNDER REVIEW", "under_review"},
		{"sanctioned", "sanctioned"},
		{"tolerated", "tolerated"},
		{"replace", "replace"},
		{"invalid", ""},
	}
	for _, tc := range cases {
		if got := NormalizeDiscoveryReviewDisposition(tc.in); got != tc.want {
			t.Errorf("NormalizeDiscoveryReviewDisposition(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	q := ParseDiscoveryAppsQuery(url.Values{"review_state": {"under review"}}, nil)
	if q.ReviewDisposition != "under_review" {
		t.Fatalf("ParseDiscoveryAppsQuery review_state = %q, want under_review", q.ReviewDisposition)
	}
}

func TestFindingsRulesQuery(t *testing.T) {
	query := ParseFindingsRulesQuery("/findings/rulesets/core", url.Values{
		"q":          {" MFA "},
		"status":     {"NOT-APPLICABLE"},
		"severity":   {"HIGH"},
		"monitoring": {"invalid"},
	})

	if query.Q != "MFA" || query.Status != "not_applicable" || query.Severity != "high" || query.Monitoring != "" {
		t.Fatalf("query = %#v", query)
	}
	want := "/findings/rulesets/core?q=MFA&severity=high&status=not_applicable"
	if query.Href() != want || query.FilterCount() != 2 {
		t.Fatalf("href=%q filterCount=%d", query.Href(), query.FilterCount())
	}
}

func TestParseCredentialsQuery(t *testing.T) {
	sources := []SourceSelection{
		{Kind: "github", Name: "acme"},
		{Kind: "entra", Name: "tenant-1"},
	}

	query := ParseCredentialsQuery(url.Values{
		"source_name":     {"acme"},
		"risk_level":      {"High"},
		"expiry_state":    {"expired"},
		"expires_in_days": {"99999"},
		"page":            {"3"},
	}, sources)
	if query.Source != (SourceSelection{Kind: "github"}) || query.RiskLevel != "high" || query.ExpiryState != "expired" || query.ExpiresInDays != 3650 || query.Page != 3 {
		t.Fatalf("query = %#v", query)
	}
	if href := query.SegmentCritical().Href(); href != "/credentials?risk_level=critical%2Chigh&source_kind=github" {
		t.Fatalf("SegmentCritical().Href() = %q", href)
	}
	if href := query.SegmentPendingApproval().Href(); href != "/credentials?source_kind=github&status=pending_approval" {
		t.Fatalf("SegmentPendingApproval().Href() = %q", href)
	}
	if href := query.SegmentExpiringSoon().Href(); href != "/credentials?expires_in_days=30&expiry_state=active&source_kind=github" {
		t.Fatalf("SegmentExpiringSoon().Href() = %q", href)
	}

	// source_name alone is an explicit scoping param and must not force expiry_state=active (BUG094).
	bySourceName := ParseCredentialsQuery(url.Values{"source_name": {"acme"}}, sources)
	if bySourceName.Source != (SourceSelection{Kind: "github"}) || bySourceName.ExpiryState != "" {
		t.Fatalf("ParseCredentialsQuery(source_name only) = %#v, want Source={Kind:github} and ExpiryState empty", bySourceName)
	}
}

func TestParseIdentitiesQueryCanonicalizesSourceNameCasingWhenSourceKindSet(t *testing.T) {
	sources := []SourceSelection{
		{Kind: "github", Name: "acme"},
		{Kind: "okta", Name: "Acme.Okta.com"},
	}

	got := ParseIdentitiesQuery(url.Values{
		"source_kind": {"github"},
		"source_name": {"ACME"},
	}, sources)
	if got.Source != (SourceSelection{Kind: "github", Name: "acme"}) {
		t.Fatalf("Source = %#v, want {Kind:github Name:acme}", got.Source)
	}
}

func TestCredentialAllSegmentPreservesExpiredRows(t *testing.T) {
	initial := ParseCredentialsQuery(nil, nil)
	if initial.ExpiryState != "active" {
		t.Fatal("unfiltered landing page must default to active credentials")
	}
	all := initial.ClearSegments()
	for _, href := range []string{all.Href(), all.ExportHref(), all.WithPage(2).WithPage(1).Href()} {
		target, err := url.Parse(href)
		if err != nil {
			t.Fatal(err)
		}
		if got := ParseCredentialsQuery(target.Query(), nil); got.ExpiryState != "" || got.HasFilters() {
			t.Fatalf("following %q narrowed the All segment to %+v", href, got)
		}
	}
}

func TestParseNonNegativeInt(t *testing.T) {
	cases := []struct {
		name     string
		raw      string
		maxValue int
		want     int
	}{
		{name: "empty returns zero", raw: " ", maxValue: 3650, want: 0},
		{name: "invalid syntax returns zero", raw: "abc", maxValue: 3650, want: 0},
		{name: "negative returns zero", raw: "-42", maxValue: 3650, want: 0},
		{name: "negative overflow returns zero", raw: "-99999999999999999999", maxValue: 3650, want: 0},
		{name: "in-range value preserved", raw: "30", maxValue: 3650, want: 30},
		{name: "above max clamped", raw: "99999", maxValue: 3650, want: 3650},
		{name: "above int64 clamped to max", raw: "99999999999999999999", maxValue: 3650, want: 3650},
		{name: "unbounded max capped at MaxInt32", raw: "2147483648", maxValue: 0, want: math.MaxInt32},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := parseNonNegativeInt(tc.raw, tc.maxValue); got != tc.want {
				t.Fatalf("parseNonNegativeInt(%q, %d) = %d, want %d", tc.raw, tc.maxValue, got, tc.want)
			}
		})
	}
}

func TestAppAssetsQuery(t *testing.T) {
	sources := []SourceSelection{{Kind: "github", Name: "acme"}}

	query := ParseAppAssetsQuery(url.Values{
		"source_name": {"acme"},
		"asset_kind":  {"repository"},
		"q":           {"api"},
		"page":        {"2"},
	}, sources)
	want := "/app-assets?asset_kind=repository&page=2&q=api&source_kind=github"
	if query.Href() != want {
		t.Fatalf("href = %q, want %q", query.Href(), want)
	}

	connected := ParseAppAssetsQuery(url.Values{
		"source_kind": {"google_workspace"},
		"asset_kind":  {"google_oauth_client"},
	}, nil)
	if !connected.IsConnectedAppsSlice() {
		t.Fatalf("expected connected apps slice: %#v", connected)
	}
	other := ParseAppAssetsQuery(url.Values{
		"source_kind": {"github"},
		"asset_kind":  {"google_oauth_client"},
	}, nil)
	if other.IsConnectedAppsSlice() {
		t.Fatalf("unexpected connected apps slice after source change: %#v", other)
	}
}

func TestParseDiscoveryQueries(t *testing.T) {
	sources := []SourceSelection{
		{Kind: "okta", Name: "acme.okta.com"},
		{Kind: "entra", Name: "tenant-1"},
	}

	apps := ParseDiscoveryAppsQuery(url.Values{
		"source_name":   {"tenant-1"},
		"managed_state": {"managed"},
		"risk_level":    {"critical"},
		"review_state":  {"unreviewed"},
		"page":          {"2"},
	}, sources)
	wantApps := "/discovery/apps?managed_state=managed&page=2&review_state=unreviewed&risk_level=critical&source_kind=entra"
	if apps.Href() != wantApps {
		t.Fatalf("href = %q, want %q", apps.Href(), wantApps)
	}

	hotspots := ParseDiscoveryHotspotsQuery(url.Values{"source_name": {"acme.okta.com"}}, sources)
	if hotspots.Source != (SourceSelection{Kind: "okta"}) || hotspots.FilterCount() != 1 {
		t.Fatalf("hotspots = %#v (FilterCount=%d)", hotspots, hotspots.FilterCount())
	}
}

func TestConnectedAppsQuery(t *testing.T) {
	query := ParseConnectedAppsQuery(url.Values{
		"q":                {"drive"},
		"governance_state": {"in_review"},
		"page":             {"2"},
	})
	want := "/app-assets?asset_kind=google_oauth_client&governance_state=in_review&page=2&q=drive&source_kind=google_workspace"
	if query.Href() != want {
		t.Fatalf("href = %q, want %q", query.Href(), want)
	}
	if got := query.WithPage(1).Href(); got != "/app-assets?asset_kind=google_oauth_client&governance_state=in_review&q=drive&source_kind=google_workspace" {
		t.Fatalf("WithPage(1).Href() = %q", got)
	}

	legacy := ParseConnectedAppsQuery(url.Values{
		"q":            {"drive"},
		"review_state": {"needs_revocation"},
		"page":         {"2"},
	})
	wantLegacy := "/app-assets?asset_kind=google_oauth_client&governance_state=action_required&page=2&q=drive&source_kind=google_workspace"
	if legacy.Href() != wantLegacy {
		t.Fatalf("legacy href = %q, want %q", legacy.Href(), wantLegacy)
	}
	if got := ParseConnectedAppsQuery(url.Values{"governance_state": {"under_review"}}).GovernanceState; got != "in_review" {
		t.Fatalf("governance state = %q, want in_review", got)
	}
}

func TestParseNonHumanIdentitiesQuery(t *testing.T) {
	sources := []SourceSelection{
		{Kind: "github", Name: "acme"},
		{Kind: "entra", Name: "tenant-1"},
	}

	query := ParseNonHumanIdentitiesQuery(url.Values{
		"source_name":      {"tenant-1"},
		"q":                {" svc "},
		"principal_type":   {"SERVICE"},
		"owner_presence":   {"unknown"},
		"governance_state": {"action_required"},
		"risk_level":       {"HIGH"},
		"activity_state":   {"stale"},
		"freshness_state":  {"STALE"},
		"sort_by":          {"risk"},
		"page":             {"0"},
	}, sources)
	if query.Source != (SourceSelection{Kind: "entra", Name: "tenant-1"}) || query.Q != "svc" || query.PrincipalType != "service" || query.OwnerPresence != "unknown" || query.GovernanceState != "action_required" || query.RiskLevel != "high" || query.ActivityState != "stale" || query.FreshnessState != "stale" || query.SortDir != "desc" || query.Page != 1 {
		t.Fatalf("query = %#v", query)
	}
	if got := query.TrackingSignature(); got != "activity_state=stale&freshness_state=stale&governance_state=action_required&owner_presence=unknown&principal_type=service&q=svc&risk_level=high&sort_by=risk&sort_dir=desc&source_kind=entra&source_name=tenant-1" {
		t.Fatalf("signature = %q", got)
	}

	dropped := ParseNonHumanIdentitiesQuery(url.Values{
		"source_kind":      {"entra"},
		"source_name":      {"tenant-1"},
		"principal_type":   {"reference"},
		"owner_presence":   {"missing"},
		"governance_state": {"under_review"},
		"sort_by":          {"owner"},
		"sort_dir":         {"sideways"},
		"page":             {"2"},
	}, sources)
	want := "/non-human-identities?page=2&sort_by=owner&sort_dir=asc&source_kind=entra&source_name=tenant-1"
	if dropped.Href() != want || dropped.PrincipalType != "" || dropped.OwnerPresence != "" || dropped.GovernanceState != "" {
		t.Fatalf("dropped = %#v href=%q", dropped, dropped.Href())
	}
}

func TestBasicListQuery(t *testing.T) {
	opts := BasicListOptions{
		StateAliases: []string{"status"},
		NormalizeState: func(raw string) string {
			if raw == "active" || raw == "inactive" {
				return raw
			}
			return ""
		},
	}

	query := ParseBasicListQuery("/accounts/okta", url.Values{"q": {"alice"}, "status": {"active"}, "page": {"2"}}, opts)
	if query.State != "active" || query.Page != 2 || query.Href() != "/accounts/okta?page=2&q=alice&state=active" || query.WithPage(1).Href() != "/accounts/okta?q=alice&state=active" {
		t.Fatalf("query = %#v href=%q", query, query.Href())
	}

	explicit := ParseBasicListQuery("/accounts/okta", url.Values{"state": {"inactive"}, "status": {"invalid"}}, opts)
	if explicit.State != "inactive" {
		t.Fatalf("state = %q, want inactive", explicit.State)
	}
	invalid := ParseBasicListQuery("/accounts/okta", url.Values{"status": {"invalid"}}, opts)
	if invalid.State != "" || invalid.HasFilters() {
		t.Fatalf("invalid = %#v", invalid)
	}
}
