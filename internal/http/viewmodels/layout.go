package viewmodels

type LayoutData struct {
	UnreadableConnectors        []string
	Title                       string
	CSRFToken                   string
	UserEmail                   string
	UserRole                    string
	IsAdmin                     bool
	FindingsRulesets            []FindingsRulesetItem
	GoogleWorkspaceEnabled      bool
	GoogleWorkspaceConfigured   bool
	GitHubOrg                   string
	GitHubEnabled               bool
	GitHubConfigured            bool
	DatadogSite                 string
	DatadogEnabled              bool
	DatadogConfigured           bool
	AWSIdentityCenterEnabled    bool
	AWSIdentityCenterConfigured bool
	EntraEnabled                bool
	EntraConfigured             bool
	Toast                       *ToastViewData
	ActivePath                  string
	CommandSearch               CommandSearchViewData
}
