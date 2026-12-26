package querystate

import (
	"net/url"
	"strings"
)

type AppsQuery struct {
	Q           string
	Integration string // "", "connected", "not_connected"
	Status      string // "", "ACTIVE", "INACTIVE", etc.
	Page        int
}

func ParseAppsQuery(values url.Values) AppsQuery {
	return AppsQuery{
		Q:           strings.TrimSpace(values.Get("q")),
		Integration: normalizeAllowed(values.Get("integration"), "connected", "not_connected"),
		Status:      strings.ToUpper(strings.TrimSpace(values.Get("status"))),
		Page:        parsePage(values.Get("page")),
	}
}

func (q AppsQuery) Values() url.Values {
	values := url.Values{}
	setIfNotEmpty(values, "q", q.Q)
	setIfNotEmpty(values, "integration", q.Integration)
	setIfNotEmpty(values, "status", q.Status)
	setIfPage(values, q.Page)
	return values
}

func (q AppsQuery) Href() string {
	return encodeURL("/assigned-apps", q.Values())
}

func (q AppsQuery) WithPage(page int) AppsQuery {
	q.Page = max(page, 1)
	return q
}

func (q AppsQuery) HasFilters() bool {
	return q.Q != "" || q.Integration != "" || q.Status != ""
}
