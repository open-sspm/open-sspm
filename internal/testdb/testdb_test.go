package testdb

import (
	"strings"
	"testing"
)

func TestSanitizedNamePrefixFitsPostgreSQLIdentifierLimit(t *testing.T) {
	t.Parallel()

	longPrefixes := []string{
		"event_evaluation_findings_skip_invalid",
		"event_evaluation_queue_heartbeat",
		"okta_app_group_assignment_group",
		"findings_ruleset_all_configured",
		strings.Repeat("very_long_test_database_prefix_", 4),
	}
	for _, raw := range longPrefixes {
		prefix := sanitizedNamePrefix(raw)
		fullName := prefix + strings.Repeat("a", uuidHexLen)
		if len(fullName) > pgMaxIdentifierBytes {
			t.Fatalf("db name for %q has len %d > %d (%q)", raw, len(fullName), pgMaxIdentifierBytes, fullName)
		}
		if !strings.HasSuffix(prefix, "_") {
			t.Fatalf("prefix %q does not end with underscore", prefix)
		}
	}
}
