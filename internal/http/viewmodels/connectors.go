package viewmodels

type ConnectorAlert struct {
	Class   string
	Title   string
	Message string
}

type OktaConnectorViewData struct {
	Enabled                    bool
	Configured                 bool
	Domain                     string
	EventInboxMode             string
	TokenMasked                string
	HasToken                   bool
	DiscoveryEnabled           bool
	EventHookEnabled           bool
	EventHookMasked            string
	HasEventHookSecret         bool
	EventBridgeEnabled         bool
	EventBridgeMasked          string
	HasEventBridgeSecret       bool
	Authoritative              bool
	EventInboxStatusVisible    bool
	EventInboxStatusLabel      string
	EventInboxNeedsAttention   bool
	EventInboxLastReceived     string
	EventInboxLastProcessed    string
	EventInboxQueueLabel       string
	EventInboxDeadLetterLabel  string
	EventInboxLastError        string
	EventInboxCompletenessNote string
}

type GoogleWorkspaceConnectorViewData struct {
	Enabled               bool
	Configured            bool
	CustomerID            string
	PrimaryDomain         string
	DelegatedAdminEmail   string
	AuthType              string
	ServiceAccountMask    string
	HasServiceAccountJSON bool
	ServiceAccountEmail   string
	DiscoveryEnabled      bool
}

type GitHubConnectorViewData struct {
	Enabled     bool
	Configured  bool
	Org         string
	APIBase     string
	Enterprise  string
	SCIMEnabled bool
	TokenMasked string
	HasToken    bool
}

type DatadogConnectorViewData struct {
	Enabled      bool
	Configured   bool
	Site         string
	APIKeyMasked string
	AppKeyMasked string
	HasAPIKey    bool
	HasAppKey    bool
}

type AWSIdentityCenterConnectorViewData struct {
	Enabled          bool
	Configured       bool
	Region           string
	Name             string
	InstanceARN      string
	IdentityStoreID  string
	AuthType         string
	AccessKeyIDMask  string
	HasAccessKeyID   bool
	SecretKeyMask    string
	HasSecretKey     bool
	SessionTokenMask string
	HasSessionToken  bool
}

type VaultConnectorViewData struct {
	Enabled             bool
	Configured          bool
	Address             string
	Namespace           string
	Name                string
	AuthType            string
	TokenMasked         string
	HasToken            bool
	AppRoleMountPath    string
	HasAppRoleRoleID    bool
	AppRoleSecretMasked string
	HasAppRoleSecretID  bool
	ScanAuthRoles       bool
	TLSSkipVerify       bool
	HasTLSCACert        bool
}

type EntraConnectorViewData struct {
	Enabled            bool
	Configured         bool
	TenantID           string
	ClientID           string
	ClientSecretMasked string
	HasClientSecret    bool
	DiscoveryEnabled   bool
	Authoritative      bool
}

type ConnectorsViewData struct {
	// UnreadableEnabled records the saved enabled flag only for configurations that failed to load.
	UnreadableEnabled map[string]bool
	Layout            LayoutData
	Alert             *ConnectorAlert
	SavedName         string
	OpenKind          string
	Okta              OktaConnectorViewData
	GoogleWorkspace   GoogleWorkspaceConnectorViewData
	GitHub            GitHubConnectorViewData
	Datadog           DatadogConnectorViewData
	AWSIdentityCenter AWSIdentityCenterConnectorViewData
	Entra             EntraConnectorViewData
	Vault             VaultConnectorViewData
}
