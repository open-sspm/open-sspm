package connectorui

import (
	"fmt"
	"net/url"
	"strings"

	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
)

type StatePresenter struct {
	state registry.ConnectorState
}

func NewStatePresenter(state registry.ConnectorState) StatePresenter {
	return StatePresenter{state: state}
}

func (p StatePresenter) Subtitle() string {
	return connectorSubtitle(p.kind(), p.state.Config, p.state.Configured)
}

func (p StatePresenter) StatusClass() string {
	if strings.TrimSpace(p.state.ConfigError) != "" {
		return "badge bg-rose-100 text-rose-800 dark:bg-rose-900/50 dark:text-rose-100"
	}
	if !p.state.Configured {
		return "badge bg-amber-100 text-amber-800 dark:bg-amber-900/50 dark:text-amber-100"
	}
	if !p.state.Enabled {
		return "badge bg-amber-100 text-amber-800 dark:bg-amber-900/50 dark:text-amber-100"
	}
	return "text-xs text-muted-foreground"
}

func (p StatePresenter) Coverage() string {
	metrics := p.state.Metrics
	if metrics == nil {
		return "Coverage unavailable"
	}
	if p.kind() == configstore.KindOkta {
		return fmt.Sprintf("%d users · %d apps", metrics.Total, metrics.Extras["apps"])
	}
	return fmt.Sprintf("%d of %d linked", metrics.Anchored, metrics.Total)
}

func (p StatePresenter) PrimaryHref() string {
	if p.state.Configured && p.state.Enabled {
		if href := connectorBrowseUsersHref(p.kind()); href != "" {
			return href
		}
	}
	return SettingsHrefForKind(p.kind())
}

func (p StatePresenter) PrimaryLabel() string {
	if p.state.Configured && p.state.Enabled {
		if p.kind() == configstore.KindVault {
			return "Browse assets"
		}
		return "Browse users"
	}
	return "Configure"
}

func (p StatePresenter) SecondaryHref() string {
	if p.state.Configured && p.state.Enabled {
		return ConnectorNeedsAnchorHref(p.kind(), p.state.SourceName)
	}
	return ""
}

func (p StatePresenter) SecondaryLabel() string {
	if p.state.Configured && p.state.Enabled {
		if p.kind() != configstore.KindOkta && p.state.Metrics != nil {
			return fmt.Sprintf("%d unlinked", p.state.Metrics.NeedsAnchor)
		}
		return connectorSecondaryLabel(p.kind())
	}
	return ""
}

func (p StatePresenter) kind() string {
	if p.state.Definition == nil {
		return ""
	}
	return strings.TrimSpace(p.state.Definition.Kind())
}

func SettingsHrefForKind(kind string) string {
	kind = strings.TrimSpace(kind)
	if kind == "" {
		return "/settings/connectors"
	}
	return "/settings/connectors?open=" + url.QueryEscape(kind)
}

func connectorSubtitle(kind string, cfg any, configured bool) string {
	if configured {
		if subtitle := configuredSubtitle(kind, cfg); subtitle != "" {
			return subtitle
		}
	}
	return defaultSubtitle(kind)
}

func configuredSubtitle(kind string, cfg any) string {
	switch strings.TrimSpace(kind) {
	case configstore.KindOkta:
		if c, ok := cfg.(configstore.OktaConfig); ok && strings.TrimSpace(c.Domain) != "" {
			return "Domain " + strings.TrimSpace(c.Domain)
		}
	case configstore.KindGoogleWorkspace:
		if c, ok := cfg.(configstore.GoogleWorkspaceConfig); ok {
			if strings.TrimSpace(c.PrimaryDomain) != "" {
				return "Domain " + strings.TrimSpace(c.PrimaryDomain)
			}
			if strings.TrimSpace(c.CustomerID) != "" {
				return "Customer " + strings.TrimSpace(c.CustomerID)
			}
		}
	case configstore.KindEntra:
		if c, ok := cfg.(configstore.EntraConfig); ok && strings.TrimSpace(c.TenantID) != "" {
			return "Tenant " + strings.TrimSpace(c.TenantID)
		}
	case configstore.KindGitHub:
		if c, ok := cfg.(configstore.GitHubConfig); ok && strings.TrimSpace(c.Org) != "" {
			return "Org " + strings.TrimSpace(c.Org)
		}
	case configstore.KindDatadog:
		if c, ok := cfg.(configstore.DatadogConfig); ok && strings.TrimSpace(c.Site) != "" {
			return "Site " + strings.TrimSpace(c.Site)
		}
	case configstore.KindAWSIdentityCenter:
		if c, ok := cfg.(configstore.AWSIdentityCenterConfig); ok {
			name := strings.TrimSpace(c.Name)
			if name == "" {
				name = strings.TrimSpace(c.Region)
			}
			if name != "" {
				return "Instance " + name
			}
		}
	case configstore.KindVault:
		if c, ok := cfg.(configstore.VaultConfig); ok {
			source := strings.TrimSpace(c.Normalized().SourceName())
			if source != "" {
				return "Source " + source
			}
		}
	}
	return ""
}

func defaultSubtitle(kind string) string {
	switch strings.TrimSpace(kind) {
	case configstore.KindOkta:
		return "Syncs Okta users and app assignments."
	case configstore.KindGoogleWorkspace:
		return "Users, groups, OAuth grants, and token audits from Google Workspace."
	case configstore.KindEntra:
		return "Users and access via Microsoft Graph."
	case configstore.KindGitHub:
		return "Organization members and permissions."
	case configstore.KindDatadog:
		return "Users and roles."
	case configstore.KindAWSIdentityCenter:
		return "Account assignments via permission sets."
	case configstore.KindVault:
		return "Identity entities, policies, mounts, and auth roles."
	default:
		return ""
	}
}

func connectorBrowseUsersHref(kind string) string {
	switch strings.TrimSpace(kind) {
	case "vault":
		return "/app-assets?source_kind=vault"
	case "okta":
		return "/accounts/okta"
	case "entra":
		return "/accounts/entra"
	case "google_workspace":
		return "/accounts/google-workspace"
	case "github":
		return "/accounts/github"
	case "datadog":
		return "/accounts/datadog"
	case "aws_identity_center":
		return "/accounts/aws"
	default:
		return ""
	}
}

func ConnectorNeedsAnchorHref(kind, sourceName string) string {
	switch strings.TrimSpace(kind) {
	case "okta":
		return "/assigned-apps"
	case "entra":
		return "/accounts/needs-anchor/entra"
	case "google_workspace":
		return "/accounts/needs-anchor/google-workspace"
	case "github", "datadog":
		sourceName = strings.TrimSpace(sourceName)
		if sourceName != "" {
			return fmt.Sprintf("/accounts/needs-anchor/%s/%s", kind, url.PathEscape(sourceName))
		}
	case "aws_identity_center":
		return "/accounts/needs-anchor/aws"
	}
	return ""
}

func connectorSecondaryLabel(kind string) string {
	switch strings.TrimSpace(kind) {
	case "okta":
		return "Browse apps"
	case "entra", "google_workspace", "github", "datadog", "aws_identity_center":
		return "Unlinked accounts"
	default:
		return ""
	}
}
