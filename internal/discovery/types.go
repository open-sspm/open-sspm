package discovery

const (
	SignalKindIDPSSO      = "idp_sso"
	SignalKindOAuth       = "oauth_grant"
	SignalKindAssignment  = "app_assignment"
	ManagedStateManaged   = "managed"
	ManagedStateUnmanaged = "unmanaged"
)

type CanonicalInput struct {
	SourceKind       string
	SourceName       string
	SourceAppID      string
	SourceAppName    string
	SourceDomain     string
	SourceVendorName string
	SourceCategory   string
	EntraAppID       string
}

type AppMetadata struct {
	CanonicalKey string
	DisplayName  string
	Domain       string
	VendorName   string
	Category     string
}
