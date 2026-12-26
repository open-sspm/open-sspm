package aws

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-sspm/open-sspm/internal/connectors/registry"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/records"
	"github.com/open-sspm/open-sspm/internal/tail"
)

const (
	AWSCloudTrailTailResource        = "cloudtrail_lookup"
	awsCloudTrailTailChannel         = "cloudtrail_tail"
	awsCloudTrailTailDefaultLookback = 15 * time.Minute
	awsCloudTrailTailOverlap         = 5 * time.Minute
)

func (i *AWSIntegration) cloudTrailTailSpec() tail.WatermarkTailSpec[CloudTrailEvent] {
	spec := tail.WatermarkTailSpec[CloudTrailEvent]{
		SourceKind:       "aws",
		Resource:         AWSCloudTrailTailResource,
		Channel:          awsCloudTrailTailChannel,
		DefaultLookback:  awsCloudTrailTailDefaultLookback,
		Overlap:          awsCloudTrailTailOverlap,
		Label:            "aws cloudtrail",
		ResourceErrLabel: "aws",
		Stage:            "tail-cloudtrail",
		StartMessage:     "tailing AWS CloudTrail events",
		ListErrPrefix:    "aws list CloudTrail events",
		WriteErrPrefix:   "write canonical AWS CloudTrail events",
		CompleteFormat:   "tailed %d CloudTrail events since %s",
		LogCompleteMsg:   "aws cloudtrail tail complete",
		Disabled:         i == nil || i.client == nil || i.client.cloudtrail == nil,
	}
	if i != nil {
		spec.SourceName = i.sourceName
		if i.client != nil {
			spec.List = i.client.ListCloudTrailEvents
		}
		spec.Convert = func(event CloudTrailEvent) (tail.WatermarkEventResult, error) {
			if event.Timestamp.IsZero() {
				return tail.WatermarkEventResult{}, fmt.Errorf("aws CloudTrail event %q is missing timestamp", event.ID)
			}
			record, err := awsCanonicalCloudTrailEventRecord(i.sourceName, awsCloudTrailTailChannel, event)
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

func (i *AWSIntegration) runCloudTrailTail(ctx context.Context, q *gen.Queries, pool *pgxpool.Pool, report func(registry.Event)) error {
	return tail.RunWatermarkTail(ctx, q, pool, report, i.cloudTrailTailSpec())
}

func (i *AWSIntegration) tailCloudTrailWithCursor(ctx context.Context, pool *pgxpool.Pool, runID int64, resource string) (tail.WatermarkStats, error) {
	spec := i.cloudTrailTailSpec()
	if resource != "" {
		spec.Resource = resource
	}
	return tail.TailWatermarkWithCursor(ctx, pool, runID, spec)
}

func awsCanonicalCloudTrailEventRecord(sourceName, channel string, event CloudTrailEvent) (records.EventRecord, error) {
	raw := map[string]any{}
	if len(event.RawJSON) > 0 {
		if err := json.Unmarshal(event.RawJSON, &raw); err != nil {
			return records.EventRecord{}, fmt.Errorf("decode AWS CloudTrail event %s: %w", event.ID, err)
		}
	}
	targets := []records.TargetRef{
		{
			Kind: "aws_service",
			ID:   strings.TrimSpace(event.Source),
			Name: strings.TrimSpace(event.Name),
			Role: "resource",
		},
	}
	return records.EventRecord{
		Source: records.SourceRef{
			Kind: "aws",
			Name: sourceName,
		},
		Channel:         strings.TrimSpace(channel),
		ProviderEventID: strings.TrimSpace(event.ID),
		DedupeKeyValue:  "provider:" + strings.TrimSpace(event.ID),
		EventType:       "aws.cloudtrail." + strings.ToLower(strings.TrimSpace(event.Name)),
		Category:        "aws.cloudtrail",
		Action:          strings.TrimSpace(event.Name),
		OccurredAt:      event.Timestamp,
		ObservedAt:      event.Timestamp,
		Actor: records.ActorRef{
			Kind:        "aws_principal",
			DisplayName: strings.TrimSpace(event.Username),
		},
		Targets: targets,
		Envelope: map[string]any{
			"event_source":  strings.TrimSpace(event.Source),
			"access_key_id": strings.TrimSpace(event.AccessKeyID),
		},
		Raw: raw,
	}, nil
}
