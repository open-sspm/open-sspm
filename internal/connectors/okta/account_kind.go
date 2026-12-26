package okta

import "github.com/open-sspm/open-sspm/internal/connectors/registry"

func oktaAccountKind(user User) string {
	return registry.ClassifyHumanOrNonHumanFromSignals(user.DisplayName, user.Email)
}
