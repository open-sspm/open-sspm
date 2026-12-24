package viewmodels

type GlobalViewData struct {
	Layout LayoutData
	Cards  []GlobalViewAppCard
}

type GlobalViewAppCard struct {
	Kind           string
	Name           string
	Subtitle       string
	StatusLabel    string
	StatusClass    string
	IsActive       bool // configured + enabled + no config error
	LastSync       TimeDisplay
	Coverage       string
	PrimaryHref    string
	PrimaryLabel   string
	SecondaryHref  string
	SecondaryLabel string
}
