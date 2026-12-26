package querystate

import (
	"maps"
	"net/url"
	"strings"

	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
)

const NonHumanIdentitiesBasePath = "/non-human-identities"

type NonHumanIdentitiesQuery struct {
	Source          SourceSelection
	Q               string
	PrincipalType   string
	OwnerPresence   string
	GovernanceState string
	RiskLevel       string
	ActivityState   string
	FreshnessState  string
	SortBy          string
	SortDir         string
	Page            int
}

func ParseNonHumanIdentitiesQuery(values url.Values, sources []SourceSelection) NonHumanIdentitiesQuery {
	sortBy := normalizeNonHumanIdentitiesSortBy(values.Get("sort_by"))
	return NonHumanIdentitiesQuery{
		Source:          parseIdentitySourceSelection(values, sources),
		Q:               strings.TrimSpace(values.Get("q")),
		PrincipalType:   normalizeAllowed(values.Get("principal_type"), "service", "bot", "app"),
		OwnerPresence:   normalizeAllowed(values.Get("owner_presence"), "owned", "unknown"),
		GovernanceState: normalizeAllowed(values.Get("governance_state"), "unreviewed", "in_review", "approved", "action_required", "ticketed"),
		RiskLevel:       NormalizeCredentialRiskLevel(values.Get("risk_level")),
		ActivityState:   normalizeIdentityActivityState(values.Get("activity_state")),
		FreshnessState:  normalizeAllowed(values.Get("freshness_state"), "current", "stale", "unknown"),
		SortBy:          sortBy,
		SortDir:         normalizeNonHumanIdentitiesSortDir(values.Get("sort_dir"), sortBy),
		Page:            parsePage(values.Get("page")),
	}
}

func (q NonHumanIdentitiesQuery) Values() url.Values {
	values := url.Values{}
	setIfNotEmpty(values, "source_kind", configstore.NormalizeSourceKind(q.Source.Kind))
	setIfNotEmpty(values, "source_name", q.Source.Name)
	setIfNotEmpty(values, "q", q.Q)
	setIfNotEmpty(values, "principal_type", q.PrincipalType)
	setIfNotEmpty(values, "owner_presence", q.OwnerPresence)
	setIfNotEmpty(values, "governance_state", q.GovernanceState)
	setIfNotEmpty(values, "risk_level", q.RiskLevel)
	setIfNotEmpty(values, "activity_state", q.ActivityState)
	setIfNotEmpty(values, "freshness_state", q.FreshnessState)
	setIfNotEmpty(values, "sort_by", q.SortBy)
	if q.SortBy != "" {
		setIfNotEmpty(values, "sort_dir", q.SortDir)
	}
	setIfPage(values, q.Page)
	return values
}

func (q NonHumanIdentitiesQuery) Href() string {
	return encodeURL(NonHumanIdentitiesBasePath, q.Values())
}

func (q NonHumanIdentitiesQuery) TrackingSignature() string {
	return NonHumanIdentitiesTrackingSignature(q.Values())
}

func NonHumanIdentitiesTrackingSignature(values url.Values) string {
	if len(values) == 0 {
		return ""
	}

	cloned := maps.Clone(values)
	cloned.Del("page")
	return cloned.Encode()
}

func (q NonHumanIdentitiesQuery) WithPage(page int) NonHumanIdentitiesQuery {
	q.Page = max(page, 1)
	return q
}

func (q NonHumanIdentitiesQuery) HasFilters() bool {
	return strings.TrimSpace(q.Q) != "" ||
		q.Source.Kind != "" ||
		q.Source.Name != "" ||
		q.PrincipalType != "" ||
		q.OwnerPresence != "" ||
		q.GovernanceState != "" ||
		q.RiskLevel != "" ||
		q.ActivityState != "" ||
		q.FreshnessState != ""
}

func normalizeNonHumanIdentitiesSortBy(raw string) string {
	return normalizeAllowed(raw, "principal", "principal_type", "source", "owner", "governance", "risk", "last_seen", "freshness")
}

func normalizeNonHumanIdentitiesSortDir(raw, sortBy string) string {
	sortBy = normalizeNonHumanIdentitiesSortBy(sortBy)
	if sortBy == "" {
		return ""
	}
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "asc":
		return "asc"
	case "desc":
		return "desc"
	default:
		switch sortBy {
		case "risk", "last_seen", "freshness":
			return "desc"
		default:
			return "asc"
		}
	}
}
