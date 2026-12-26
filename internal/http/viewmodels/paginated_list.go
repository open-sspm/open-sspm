package viewmodels

import (
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/http/querystate"
)

type PaginatedListPageData struct {
	Layout        LayoutData
	ShowingFrom   int
	ShowingTo     int
	TotalCount    int64
	Page          int
	TotalPages    int
	EmptyStateMsg string
}

type SourceAccountsNeedingAnchorPageData struct {
	ConnectorName string
	SourceKind    string
	SourceName    string
	ResultsID     string
	PaginatedListPageData
	Users    []gen.ListSourceAccountsNeedingAnchorPageBySourceAndQueryRow
	Query    querystate.BasicListQuery
	HasUsers bool
}

type LinkTargetsViewData struct {
	Layout       LayoutData
	Account      gen.GetManualLinkAccountRow
	AccountLabel string
	QueueHref    string
	Search       string
	Targets      []gen.ListManualLinkTargetsRow
	More         bool
}
