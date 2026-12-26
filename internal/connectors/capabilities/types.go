package capabilities

import (
	"context"
	"time"

	"github.com/open-sspm/open-sspm/internal/records"
)

type Capabilities struct {
	Push      *PushCapability
	Tail      *TailCapability
	Full      *FullCapability
	Discovery *DiscoveryCapability
}

type PushCapability struct {
	Channels             []PushChannel
	DeliverySemantics    DeliverySemantics
	RequiresSubscription bool
	SubscriptionTTL      time.Duration
}

type DeliverySemantics string

const (
	DeliveryAtLeastOnce DeliverySemantics = "at_least_once"
)

type PushKind string

const (
	PushKindEventPayload PushKind = "event_payload"
	PushKindExternalBus  PushKind = "external_bus"
)

type PushChannel struct {
	Name         string
	Kind         PushKind
	BodyLimit    int64
	RequiresHMAC bool
}

type TailCapability struct {
	Resources          []TailResource
	TargetLatency      time.Duration
	MinPollInterval    time.Duration
	CursorKind         CursorKind
	CursorExpiresAfter time.Duration
	MaxBatchSize       int
}

type CursorKind string

const (
	CursorKindWatermarkOverlap CursorKind = "watermark_overlap"
)

type TailResource struct {
	Name               records.ResourceName
	ProviderResource   string
	SupportsDeletes    bool
	SupportsCheckpoint bool
}

type FullCapability struct {
	Resources           []FullResource
	RecommendedInterval time.Duration
}

type FullResource struct {
	Name                 records.ResourceName
	SnapshotCompleteness SnapshotCompleteness
	ExpireAbsentAllowed  bool
}

type SnapshotCompleteness string

const (
	SnapshotComplete   SnapshotCompleteness = "complete_snapshot"
	SnapshotBestEffort SnapshotCompleteness = "best_effort_snapshot"
	SnapshotBootstrap  SnapshotCompleteness = "bootstrap_snapshot"
)

type DiscoveryCapability struct {
	Resources           []DiscoveryResource
	RecommendedInterval time.Duration
	Incremental         bool
}

type DiscoveryResource struct {
	Name        records.ResourceName
	SignalKinds []string
}

type RecordEmitter interface {
	EmitEvent(context.Context, records.EventRecord) error
	UpsertState(context.Context, records.StateUpsert) error
	DeleteState(context.Context, records.StateDelete) error
	BeginSnapshot(context.Context, records.SnapshotBegin) error
	CompleteSnapshot(context.Context, records.SnapshotComplete) error
}
