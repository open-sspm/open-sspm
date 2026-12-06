package viewmodels

import (
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/http/querystate"
)

type PaginatedListPageData struct {
	Layout         LayoutData
	ShowingFrom    int
	ShowingTo      int
	TotalCount     int64
	Page           int
	TotalPages     int
	EmptyStateMsg  string
	EmptyStateHref string
}

type SourceAccountsNeedingAnchorPageData struct {
	PaginatedListPageData
	Users    []gen.Account
	Query    querystate.BasicListQuery
	HasUsers bool
}
