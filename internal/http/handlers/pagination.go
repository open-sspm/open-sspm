package handlers

import "context"

func paginate(totalCount int64, page, perPage int) (int, int, int) {
	if perPage < 1 {
		perPage = 1
	}
	if page < 1 {
		page = 1
	}
	denom := int64(perPage)
	totalPages := max(int((totalCount+denom-1)/denom), 1)
	if page > totalPages {
		page = totalPages
	}
	offset := (page - 1) * perPage
	return page, totalPages, offset
}

func showingRange(totalCount int64, offset, showingCount int) (int, int) {
	if totalCount <= 0 || showingCount <= 0 {
		return 0, 0
	}
	showingFrom := offset + 1
	showingTo := offset + showingCount
	if int64(showingTo) > totalCount {
		showingTo = int(totalCount)
	}
	return showingFrom, showingTo
}

// listPageIfMatches requires a successful count with the same filters as list.
func listPageIfMatches[Params, Row any](ctx context.Context, count int64, list func(context.Context, Params) ([]Row, error), params Params) ([]Row, error) {
	if count == 0 {
		return nil, nil
	}
	return list(ctx, params)
}
