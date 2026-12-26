package entra

import (
	"strings"

	"github.com/open-sspm/open-sspm/internal/connectors/registry"
)

func entraUserAccountKind(user User) string {
	return registry.ClassifyHumanOrNonHumanFromSignals(
		stringValue(user.GetDisplayName()),
		stringValue(user.GetMail()),
		stringValue(user.GetUserPrincipalName()),
		stringValue(user.GetUserType()),
	)
}

func entraServicePrincipalExternalID(id string) string {
	id = strings.TrimSpace(id)
	if id == "" {
		return ""
	}
	return "sp:" + id
}

func entraGroupExternalID(id string) string {
	id = strings.TrimSpace(id)
	if id == "" {
		return ""
	}
	return "group:" + id
}
