package aws

import (
	"strings"

	"github.com/open-sspm/open-sspm/internal/connectors/registry"
)

func awsUserAccountKind(user User) string {
	return registry.ClassifyHumanOrNonHumanFromSignals(user.DisplayName, user.Email, user.ID)
}

func awsGroupExternalID(groupID string) string {
	groupID = strings.TrimSpace(groupID)
	if groupID == "" {
		return ""
	}
	return "group:" + groupID
}
