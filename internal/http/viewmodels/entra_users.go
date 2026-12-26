package viewmodels

type EntraUserListItem struct {
	ExternalID         string
	Email              string
	DisplayName        string
	IdentityID         int64
	DirectoryRoleCount int
	EnterpriseAppCount int
}

type EntraUsersViewData struct {
	SourceAccountInventoryPageData
	Users    []EntraUserListItem
	HasUsers bool
}
