package vault

import (
	"time"

	"github.com/open-sspm/open-sspm/internal/connectors/capabilities"
	"github.com/open-sspm/open-sspm/internal/records"
)

func (i *VaultIntegration) Capabilities() capabilities.Capabilities {
	if i == nil || i.client == nil {
		return capabilities.Capabilities{}
	}
	return capabilities.Capabilities{
		Full: &capabilities.FullCapability{
			Resources: []capabilities.FullResource{
				{Name: records.ResourceIdentity, SnapshotCompleteness: capabilities.SnapshotBestEffort},
				{Name: records.ResourceGroup, SnapshotCompleteness: capabilities.SnapshotBestEffort},
				{Name: records.ResourceAppAsset, SnapshotCompleteness: capabilities.SnapshotBestEffort},
				{Name: records.ResourceEntitlement, SnapshotCompleteness: capabilities.SnapshotBestEffort},
			},
			RecommendedInterval: 4 * time.Hour,
		},
	}
}
