package viewmodels

type GitHubUserListItem struct {
	ExternalID  string
	DisplayName string
	IdentityID  int64
}

type GitHubUsersViewData struct {
	SourceAccountInventoryPageData
	Users    []GitHubUserListItem
	HasUsers bool
}
