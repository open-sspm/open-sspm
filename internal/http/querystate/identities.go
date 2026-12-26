package querystate

import (
	"net/url"
	"strings"

	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
)

type IdentitiesQuery struct {
	Source         SourceSelection
	Q              string
	IdentityType   string
	AnchorState    string
	PrivilegedOnly bool
	Status         string
	ActivityState  string
	RowState       string
	SortBy         string
	SortDir        string
	Page           int
}

func ParseIdentitiesQuery(values url.Values, sources []SourceSelection) IdentitiesQuery {
	source := parseIdentitySourceSelection(values, sources)
	sortBy := normalizeIdentitySortBy(values.Get("sort_by"))
	return IdentitiesQuery{
		Source:         source,
		Q:              strings.TrimSpace(values.Get("q")),
		IdentityType:   normalizeAllowed(values.Get("identity_type"), "human", "service", "bot", "unknown"),
		AnchorState:    normalizeAllowed(values.Get("anchor_state"), "anchored", "missing_anchor"),
		PrivilegedOnly: parseBool(values.Get("privileged")),
		Status:         normalizeIdentityStatus(values.Get("status")),
		ActivityState:  normalizeIdentityActivityState(values.Get("activity_state")),
		RowState:       normalizeAllowed(values.Get("row_state"), "action_required", "review", "healthy"),
		SortBy:         sortBy,
		SortDir:        normalizeIdentitySortDir(values.Get("sort_dir"), sortBy),
		Page:           parsePage(values.Get("page")),
	}
}

func (q IdentitiesQuery) Values() url.Values {
	values := url.Values{}
	setIfNotEmpty(values, "source_kind", configstore.NormalizeSourceKind(q.Source.Kind))
	setIfNotEmpty(values, "source_name", q.Source.Name)
	setIfNotEmpty(values, "q", q.Q)
	setIfNotEmpty(values, "identity_type", q.IdentityType)
	setIfNotEmpty(values, "anchor_state", q.AnchorState)
	setIfTrue(values, "privileged", q.PrivilegedOnly)
	setIfNotEmpty(values, "status", q.Status)
	setIfNotEmpty(values, "activity_state", q.ActivityState)
	setIfNotEmpty(values, "row_state", q.RowState)
	setIfNotEmpty(values, "sort_by", q.SortBy)
	if q.SortBy != "" {
		setIfNotEmpty(values, "sort_dir", q.SortDir)
	}
	setIfPage(values, q.Page)
	return values
}

func (q IdentitiesQuery) Href() string {
	return encodeURL("/identities", q.Values())
}

func (q IdentitiesQuery) WithPage(page int) IdentitiesQuery {
	q.Page = max(page, 1)
	return q
}

func (q IdentitiesQuery) WithActivityState(state string) IdentitiesQuery {
	q.ActivityState = normalizeIdentityActivityState(state)
	q.Page = 1
	return q
}

func (q IdentitiesQuery) WithStatus(status string) IdentitiesQuery {
	q.Status = normalizeIdentityStatus(status)
	q.Page = 1
	return q
}

// ClearSegments resets the segment-style filters while preserving source,
// search, type, and sort. It powers the "All" chip on the identities list.
func (q IdentitiesQuery) ClearSegments() IdentitiesQuery {
	q.ActivityState = ""
	q.Status = ""
	q.AnchorState = ""
	q.PrivilegedOnly = false
	q.RowState = ""
	q.Page = 1
	return q
}

func (q IdentitiesQuery) WithPrivilegedOnly(enabled bool) IdentitiesQuery {
	q.PrivilegedOnly = enabled
	q.Page = 1
	return q
}

func (q IdentitiesQuery) HasFilters() bool {
	return strings.TrimSpace(q.Q) != "" ||
		q.IdentityType != "" ||
		q.AnchorState != "" ||
		q.PrivilegedOnly ||
		q.Status != "" ||
		q.ActivityState != "" ||
		q.RowState != "" ||
		q.Source.Kind != "" ||
		q.Source.Name != ""
}

func parseIdentitySourceSelection(values url.Values, sources []SourceSelection) SourceSelection {
	selectedKind := configstore.NormalizeSourceKind(values.Get("source_kind"))
	selectedName := strings.TrimSpace(values.Get("source_name"))

	if selectedKind != "" && !hasSourceKind(selectedKind, sources) {
		selectedKind = ""
	}

	if selectedKind == "" && selectedName != "" {
		matchedKinds := map[string]struct{}{}
		canonicalName := ""
		for _, source := range sources {
			if !strings.EqualFold(strings.TrimSpace(source.Name), selectedName) {
				continue
			}
			kind := configstore.NormalizeSourceKind(source.Kind)
			if kind == "" {
				continue
			}
			if canonicalName == "" {
				canonicalName = strings.TrimSpace(source.Name)
			}
			matchedKinds[kind] = struct{}{}
		}
		switch len(matchedKinds) {
		case 0:
			selectedName = ""
		case 1:
			for kind := range matchedKinds {
				selectedKind = kind
			}
			selectedName = canonicalName
		default:
			selectedName = canonicalName
		}
	}

	if selectedKind == "" {
		return SourceSelection{Name: selectedName}
	}

	if selectedName != "" {
		selectedName = canonicalIdentitySourceName(selectedKind, selectedName, sources)
	}

	return SourceSelection{Kind: selectedKind, Name: selectedName}
}

func canonicalIdentitySourceName(kind, name string, sources []SourceSelection) string {
	kind = configstore.NormalizeSourceKind(kind)
	name = strings.TrimSpace(name)
	if kind == "" || name == "" {
		return ""
	}
	for _, source := range sources {
		if configstore.NormalizeSourceKind(source.Kind) != kind {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(source.Name), name) {
			return strings.TrimSpace(source.Name)
		}
	}
	return ""
}

func normalizeIdentityStatus(raw string) string {
	return normalizeAllowed(raw, "active", "suspended", "deleted", "unknown")
}

func normalizeIdentityActivityState(raw string) string {
	return normalizeAllowed(raw, "recent", "aging", "stale", "never_seen")
}

func normalizeIdentitySortBy(raw string) string {
	return normalizeAllowed(raw, "identity", "identity_type", "anchor", "source_type", "linked_sources", "privileged_roles", "status", "last_seen")
}

func normalizeIdentitySortDir(raw, sortBy string) string {
	if normalizeIdentitySortBy(sortBy) == "" {
		return ""
	}
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "asc":
		return "asc"
	case "desc":
		return "desc"
	default:
		return "desc"
	}
}
