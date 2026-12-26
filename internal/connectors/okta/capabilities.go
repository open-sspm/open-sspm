package okta

import (
	"strings"
	"time"

	"github.com/open-sspm/open-sspm/internal/connectors/capabilities"
	"github.com/open-sspm/open-sspm/internal/discovery"
	"github.com/open-sspm/open-sspm/internal/records"
)

const (
	PushChannelEventHook   = "event_hook"
	PushChannelEventBridge = "eventbridge"
)

func (i *OktaIntegration) Capabilities() capabilities.Capabilities {
	caps := capabilities.Capabilities{
		Push: &capabilities.PushCapability{
			Channels: []capabilities.PushChannel{
				{
					Name:      PushChannelEventHook,
					Kind:      capabilities.PushKindEventPayload,
					BodyLimit: 2 << 20,
				},
				{
					Name:      PushChannelEventBridge,
					Kind:      capabilities.PushKindExternalBus,
					BodyLimit: 2 << 20,
				},
			},
			DeliverySemantics: capabilities.DeliveryAtLeastOnce,
		},
	}
	if i == nil {
		return caps
	}
	if i.client != nil || i.systemLogLister != nil {
		caps.Tail = &capabilities.TailCapability{
			Resources: []capabilities.TailResource{
				{
					Name:               records.ResourceAuditEvent,
					ProviderResource:   SystemLogTailResource,
					SupportsCheckpoint: true,
				},
			},
			TargetLatency:   5 * time.Minute,
			MinPollInterval: time.Minute,
			CursorKind:      capabilities.CursorKindWatermarkOverlap,
			MaxBatchSize:    1000,
		}
	}
	if i.client != nil {
		caps.Full = &capabilities.FullCapability{
			Resources: []capabilities.FullResource{
				{Name: records.ResourceIdentity, SnapshotCompleteness: capabilities.SnapshotComplete, ExpireAbsentAllowed: true},
				{Name: records.ResourceGroup, SnapshotCompleteness: capabilities.SnapshotComplete, ExpireAbsentAllowed: true},
				{Name: records.ResourceApplication, SnapshotCompleteness: capabilities.SnapshotComplete, ExpireAbsentAllowed: true},
				{Name: records.ResourceEntitlement, SnapshotCompleteness: capabilities.SnapshotComplete, ExpireAbsentAllowed: true},
			},
			RecommendedInterval: time.Hour,
		}
		if i.discoveryEnabled && i.discoveryPollerEnabled {
			caps.Discovery = &capabilities.DiscoveryCapability{
				Resources: []capabilities.DiscoveryResource{
					{
						Name: records.ResourceDiscoveryEvidence,
						SignalKinds: []string{
							discovery.SignalKindIDPSSO,
							discovery.SignalKindOAuth,
							discovery.SignalKindAssignment,
						},
					},
				},
				RecommendedInterval: 15 * time.Minute,
				Incremental:         true,
			}
		}
	}
	return caps
}

func IsPushChannel(channel string) bool {
	switch strings.TrimSpace(channel) {
	case PushChannelEventHook, PushChannelEventBridge:
		return true
	default:
		return false
	}
}
