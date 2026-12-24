package viewmodels

import "github.com/open-sspm/open-sspm/internal/http/querystate"

type ConnectedAppListItem struct {
	ID                       int64
	DisplayName              string
	ExternalID               string
	Status                   string
	GovernanceState          string
	GovernanceOwner          string
	GovernanceOwnerEmail     string
	LikelyOwnerCount         int
	GrantCount               int
	ActorCount               int64
	DiscoveryEventCount30d   int64
	EvidenceFreshness        string
	EvidenceConfidence       string
	EvidenceConfidenceReason string
	LastSeen                 TimeDisplay
	TicketRef                string
}

type ConnectedAppsViewData struct {
	PaginatedListPageData
	Query       querystate.ConnectedAppsQuery
	Items       []ConnectedAppListItem
	HasItems    bool
	Unavailable bool
}

type ConnectedAppSummaryView struct {
	ID                       int64
	DisplayName              string
	ExternalID               string
	SourceKind               string
	SourceName               string
	Status                   string
	GovernanceState          string
	GovernanceOwner          string
	GovernanceOwnerEmail     string
	TicketRef                string
	Notes                    string
	LikelyOwnerCount         int
	GrantCount               int
	ActorCount               int64
	DiscoverySourceCount     int64
	DiscoveryEventCount30d   int64
	EvidenceFreshness        string
	EvidenceConfidence       string
	EvidenceConfidenceReason string
	LastSeen                 TimeDisplay
	ExportHref               string
}

type ConnectedAppGrantItem struct {
	CredentialID   int64
	DisplayName    string
	UserLabel      string
	UserEmail      string
	UserExternalID string
	UserHref       string
	Status         string
	RiskLevel      string
	Scopes         []string
	LastUsedAt     TimeDisplay
	CanRevoke      bool
}

type ConnectedAppDiscoverySourceItem struct {
	DiscoveryDisplayName string
	CanonicalKey         string
	Domain               string
	VendorName           string
	ManagedState         string
	RiskLevel            string
	SourceName           string
	LastObservedAt       TimeDisplay
}

type ConnectedAppDiscoveryEventItem struct {
	SignalKind string
	ObservedAt TimeDisplay
	Actor      string
	Scopes     []string
}

type ConnectedAppShowViewData struct {
	Layout               LayoutData
	App                  ConnectedAppSummaryView
	LikelyOwners         []AppAssetOwnerItem
	Grants               []ConnectedAppGrantItem
	DiscoverySources     []ConnectedAppDiscoverySourceItem
	Events               []ConnectedAppDiscoveryEventItem
	Alert                *AlertViewData
	OwnerEmailInput      string
	GovernanceStateInput string
	TicketRefInput       string
	NotesInput           string
	EditingGovernance    bool
	HasLikelyOwners      bool
	HasGrants            bool
	HasEvidence          bool
	HasEvents            bool
}
