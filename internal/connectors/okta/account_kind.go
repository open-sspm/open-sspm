package okta

import "github.com/open-sspm/open-sspm/internal/connectors/registry"

func oktaAccountKind(user User) string {
	signal := registry.ClassifyKindFromSignals(user.DisplayName, user.Email)
	switch signal {
	case registry.AccountKindBot, registry.AccountKindService:
		return signal
	default:
		return registry.AccountKindHuman
	}
}
