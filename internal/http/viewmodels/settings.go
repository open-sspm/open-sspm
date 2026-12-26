package viewmodels

type PolicyPackSummary struct {
	Domain  string
	ID      string
	Version string
}

type SettingsViewData struct {
	Layout                LayoutData
	SyncInterval          string
	SyncDiscoveryInterval string
	SyncDiscoveryEnabled  bool
	ResyncEnabled         bool
	ResyncBanner          *AlertViewData
	PolicyPacks           []PolicyPackSummary
}
