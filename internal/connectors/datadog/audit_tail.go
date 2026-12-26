package datadog

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/configstore"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/records"
	"github.com/open-sspm/open-sspm/internal/tail"
)

const (
	DatadogAuditTailResource        = "audit_logs"
	datadogAuditTailChannel         = "audit_logs_tail"
	datadogAuditTailDefaultLookback = 15 * time.Minute
	datadogAuditTailOverlap         = 5 * time.Minute
)

func (i *DatadogIntegration) auditTailSpec() tail.WatermarkTailSpec[AuditEvent] {
	spec := tail.WatermarkTailSpec[AuditEvent]{
		SourceKind:       configstore.KindDatadog,
		Resource:         DatadogAuditTailResource,
		Channel:          datadogAuditTailChannel,
		DefaultLookback:  datadogAuditTailDefaultLookback,
		Overlap:          datadogAuditTailOverlap,
		Label:            "datadog audit",
		ResourceErrLabel: "datadog",
		Stage:            "tail-audit-logs",
		StartMessage:     "tailing Datadog Audit Logs",
		ListErrPrefix:    "datadog list audit events",
		WriteErrPrefix:   "write canonical Datadog audit events",
		CompleteFormat:   "tailed %d Audit Logs events since %s",
		LogCompleteMsg:   "datadog audit tail complete",
		Disabled:         i == nil || i.adapter == nil,
	}
	if i != nil {
		spec.SourceName = i.site
		if i.adapter != nil {
			spec.List = i.adapter.ListAuditEvents
		}
		spec.Convert = func(event AuditEvent) (tail.WatermarkEventResult, error) {
			if event.Timestamp.IsZero() {
				return tail.WatermarkEventResult{}, fmt.Errorf("datadog audit event %q is missing timestamp", event.ID)
			}
			record, err := datadogCanonicalAuditEventRecord(i.site, datadogAuditTailChannel, event)
			if err != nil {
				return tail.WatermarkEventResult{}, err
			}
			return tail.WatermarkEventResult{
				ProviderEventID: event.ID,
				OccurredAt:      event.Timestamp,
				Record:          record,
			}, nil
		}
	}
	return spec
}

func (i *DatadogIntegration) runAuditTail(ctx context.Context, q *gen.Queries, pool *pgxpool.Pool, report func(registry.Event)) error {
	return tail.RunWatermarkTail(ctx, q, pool, report, i.auditTailSpec())
}

func (i *DatadogIntegration) tailAuditEventsWithCursor(ctx context.Context, pool *pgxpool.Pool, runID int64, resource string) (tail.WatermarkStats, error) {
	spec := i.auditTailSpec()
	if resource != "" {
		spec.Resource = resource
	}
	return tail.TailWatermarkWithCursor(ctx, pool, runID, spec)
}

func datadogCanonicalAuditEventRecord(sourceName, channel string, event AuditEvent) (records.EventRecord, error) {
	raw := map[string]any{}
	if len(event.RawJSON) > 0 {
		if err := json.Unmarshal(event.RawJSON, &raw); err != nil {
			return records.EventRecord{}, fmt.Errorf("decode Datadog audit event %s: %w", event.ID, err)
		}
	}
	action := strings.TrimSpace(event.Action)
	if action == "" {
		action = "audit_event"
	}
	targets := make([]records.TargetRef, 0, 1)
	if strings.TrimSpace(event.TargetID) != "" || strings.TrimSpace(event.TargetName) != "" {
		targets = append(targets, records.TargetRef{
			Kind: "datadog_resource",
			ID:   strings.TrimSpace(event.TargetID),
			Name: strings.TrimSpace(event.TargetName),
			Role: "resource",
		})
	}

	return records.EventRecord{
		Source: records.SourceRef{
			Kind: configstore.KindDatadog,
			Name: sourceName,
		},
		Channel:         strings.TrimSpace(channel),
		ProviderEventID: strings.TrimSpace(event.ID),
		DedupeKeyValue:  "provider:" + strings.TrimSpace(event.ID),
		EventType:       "datadog.audit." + strings.ToLower(action),
		Category:        "datadog.audit",
		Action:          action,
		OccurredAt:      event.Timestamp,
		ObservedAt:      event.Timestamp,
		Actor: records.ActorRef{
			Kind:        "datadog_actor",
			ID:          strings.TrimSpace(event.ActorID),
			Email:       strings.ToLower(strings.TrimSpace(event.ActorEmail)),
			DisplayName: strings.TrimSpace(event.ActorName),
		},
		Targets: targets,
		Envelope: map[string]any{
			"service":    strings.TrimSpace(event.Service),
			"message":    strings.TrimSpace(event.Message),
			"attributes": event.Attributes,
		},
		Raw: raw,
	}, nil
}
