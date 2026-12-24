package registry

import (
	"strings"
)

// ConnectorState represents the runtime state of a connector.
type ConnectorState struct {
	Definition  ConnectorDefinition
	Config      any // Decoded, normalized config
	ConfigError string
	Enabled     bool
	Configured  bool
	SourceName  string
	Metrics     *ConnectorMetrics // nil if not fetched
}

// StatusLabel returns the human-readable status label.
func (s *ConnectorState) StatusLabel() string {
	if strings.TrimSpace(s.ConfigError) != "" {
		return "Can’t read configuration"
	}
	if !s.Configured {
		return "Not configured"
	}
	if !s.Enabled {
		return "Disabled"
	}
	return "Enabled"
}
