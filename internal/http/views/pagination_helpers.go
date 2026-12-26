package views

type pagedQuery[Q any] interface {
	WithPage(int) Q
	Href() string
}

func PageHref[Q pagedQuery[Q]](query Q) func(int) string {
	return func(page int) string {
		return query.WithPage(page).Href()
	}
}
