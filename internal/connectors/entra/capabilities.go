package entra

import (
	"time"

	"github.com/open-sspm/open-sspm/internal/connectors/capabilities"
	"github.com/open-sspm/open-sspm/internal/discovery"
	"github.com/open-sspm/open-sspm/internal/records"
)

func (i *EntraIntegration) Capabilities() capabilities.Capabilities {
	caps := capabilities.Capabilities{}
	if i == nil {
		return caps
	}
	if i.client != nil && i.discoveryEnabled {
		caps.Discovery = &capabilities.DiscoveryCapability{
			Resources: []capabilities.DiscoveryResource{
				{
					Name: records.ResourceDiscoveryEvidence,
					SignalKinds: []string{
						discovery.SignalKindIDPSSO,
						discovery.SignalKindOAuth,
					},
				},
			},
			RecommendedInterval: 15 * time.Minute,
			Incremental:         true,
		}
	}
	if i.client != nil {
		caps.Full = &capabilities.FullCapability{
			Resources: []capabilities.FullResource{
				{Name: records.ResourceIdentity, SnapshotCompleteness: capabilities.SnapshotBootstrap},
				{Name: records.ResourceGroup, SnapshotCompleteness: capabilities.SnapshotBootstrap},
				{Name: records.ResourceApplication, SnapshotCompleteness: capabilities.SnapshotBootstrap},
				{Name: records.ResourceServicePrincipal, SnapshotCompleteness: capabilities.SnapshotBootstrap},
				{Name: records.ResourceAppAsset, SnapshotCompleteness: capabilities.SnapshotBootstrap},
				{Name: records.ResourceCredential, SnapshotCompleteness: capabilities.SnapshotBestEffort},
				{Name: records.ResourceEntitlement, SnapshotCompleteness: capabilities.SnapshotBestEffort},
				{Name: records.ResourceAuditEvent, SnapshotCompleteness: capabilities.SnapshotBestEffort},
			},
			RecommendedInterval: time.Hour,
		}
	}
	return caps
}
