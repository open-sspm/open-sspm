package viewmodels

import "strings"

// HumanLinkReason maps the machine-readable identity_accounts.link_reason
// values to an operator-friendly label suitable for badges and table cells.
// Unknown values are returned verbatim with snake_case rewritten to spaces so
// new reasons surface intelligibly until a real label is wired up.
func HumanLinkReason(reason string) string {
	switch strings.TrimSpace(reason) {
	case "":
		return ""
	case "manual":
		return "Manual"
	case "manual_merge":
		return "Manual merge"
	case "manual_service":
		return "Marked service"
	case "manual_shared":
		return "Marked shared"
	case "auto_anchor":
		return "Identifier match"
	case "auto_email":
		return "Email match"
	case "auto_provisional_identity":
		return "Unconfirmed"
	case "auto_provisional_ambiguous_email":
		return "Ambiguous email"
	case "auto_provisional_conflicting_anchor":
		return "Identifier conflict"
	case "seed_migration":
		return "Imported"
	case "seed_orphan":
		return "Imported (unconfirmed)"
	}
	// Render unknown reasons as a humanized fallback so new link_reason
	// values introduced by a migration are at least readable until this
	// switch is updated.
	return strings.ReplaceAll(strings.TrimSpace(reason), "_", " ")
}
