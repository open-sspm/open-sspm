package handlers

import (
	"strings"

	"github.com/open-sspm/open-sspm/internal/http/querystate"
	"github.com/open-sspm/open-sspm/internal/http/viewmodels"
)

func programmaticQuerySources(options []viewmodels.ProgrammaticSourceOption) []querystate.SourceSelection {
	out := make([]querystate.SourceSelection, 0, len(options))
	for _, option := range options {
		kind := strings.TrimSpace(option.SourceKind)
		name := strings.TrimSpace(option.SourceName)
		if kind == "" && name == "" {
			continue
		}
		out = append(out, querystate.SourceSelection{
			Kind: kind,
			Name: name,
		})
	}
	return out
}

func normalizeActiveInactiveState(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "active":
		return "active"
	case "inactive":
		return "inactive"
	default:
		return ""
	}
}
