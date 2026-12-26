package googleworkspace

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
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
	GoogleWorkspaceReportsTailResource        = "reports_activities"
	googleWorkspaceReportsTailChannel         = "reports_tail"
	googleWorkspaceReportsTailDefaultLookback = 15 * time.Minute
	googleWorkspaceReportsTailOverlap         = 5 * time.Minute
)

func (i *GoogleWorkspaceIntegration) reportsTailSpec() tail.WatermarkTailSpec[WorkspaceActivity] {
	spec := tail.WatermarkTailSpec[WorkspaceActivity]{
		SourceKind:       configstore.KindGoogleWorkspace,
		Resource:         GoogleWorkspaceReportsTailResource,
		Channel:          googleWorkspaceReportsTailChannel,
		DefaultLookback:  googleWorkspaceReportsTailDefaultLookback,
		Overlap:          googleWorkspaceReportsTailOverlap,
		Label:            "google workspace reports",
		ResourceErrLabel: "google workspace",
		Stage:            "tail-reports",
		StartMessage:     "tailing Google Workspace Reports activities",
		ListErrPrefix:    "google workspace list Reports activities",
		WriteErrPrefix:   "write canonical Google Workspace Reports events",
		CompleteFormat:   "tailed %d Reports activities since %s",
		LogCompleteMsg:   "google workspace reports tail complete",
		Disabled:         i == nil || !i.SupportsRunMode(registry.RunModeTail),
	}
	if i != nil {
		spec.SourceName = i.customerID
		spec.List = i.listReportsTailActivities
		spec.Convert = func(activity WorkspaceActivity) (tail.WatermarkEventResult, error) {
			occurredAt, err := googleWorkspaceActivityOccurredAt(activity)
			if err != nil {
				return tail.WatermarkEventResult{}, err
			}
			record, err := googleWorkspaceCanonicalActivityRecord(i.customerID, googleWorkspaceReportsTailChannel, activity, occurredAt)
			if err != nil {
				return tail.WatermarkEventResult{}, err
			}
			return tail.WatermarkEventResult{
				ProviderEventID: googleWorkspaceActivityProviderID(activity),
				OccurredAt:      occurredAt,
				Record:          record,
			}, nil
		}
	}
	return spec
}

func (i *GoogleWorkspaceIntegration) runReportsTail(ctx context.Context, q *gen.Queries, pool *pgxpool.Pool, report func(registry.Event)) error {
	return tail.RunWatermarkTail(ctx, q, pool, report, i.reportsTailSpec())
}

func (i *GoogleWorkspaceIntegration) listReportsTailActivities(ctx context.Context, since time.Time) ([]WorkspaceActivity, error) {
	if i == nil {
		return nil, errors.New("google workspace integration is nil")
	}
	if i.reportsActivityLister != nil {
		return i.reportsActivityLister(ctx, since)
	}
	if i.client == nil {
		return nil, errors.New("google workspace client is required for Reports tail")
	}
	loginActivities, err := i.client.ListLoginActivities(ctx, &since)
	if err != nil {
		return nil, err
	}
	tokenActivities, err := i.client.ListTokenActivities(ctx, &since)
	if err != nil {
		return nil, err
	}
	activities := make([]WorkspaceActivity, 0, len(loginActivities)+len(tokenActivities))
	activities = append(activities, loginActivities...)
	activities = append(activities, tokenActivities...)
	return activities, nil
}

func googleWorkspaceCanonicalActivityRecord(sourceName, channel string, activity WorkspaceActivity, occurredAt time.Time) (records.EventRecord, error) {
	raw, err := googleWorkspaceActivityRawMap(activity)
	if err != nil {
		return records.EventRecord{}, err
	}
	applicationName := strings.TrimSpace(activity.ID.ApplicationName)
	if applicationName == "" {
		applicationName = "reports"
	}
	eventName := strings.TrimSpace(activity.EventName())
	if eventName == "" {
		eventName = "activity"
	}
	eventType := "google_workspace." + strings.ToLower(applicationName) + "." + strings.ToLower(eventName)
	providerEventID := googleWorkspaceActivityProviderID(activity)
	targets := googleWorkspaceActivityTargets(activity)

	return records.EventRecord{
		Source: records.SourceRef{
			Kind: configstore.KindGoogleWorkspace,
			Name: sourceName,
		},
		Channel:         strings.TrimSpace(channel),
		ProviderEventID: providerEventID,
		DedupeKeyValue:  googleWorkspaceActivityDedupeKey(activity, providerEventID),
		EventType:       eventType,
		Category:        "google_workspace.audit",
		Action:          strings.TrimSpace(eventName),
		OccurredAt:      occurredAt,
		ObservedAt:      occurredAt,
		Actor: records.ActorRef{
			Kind:  "google_workspace_actor",
			ID:    strings.TrimSpace(activity.Actor.ProfileID),
			Email: strings.ToLower(strings.TrimSpace(activity.Actor.Email)),
		},
		Targets: targets,
		Outcome: googleWorkspaceActivityOutcome(activity),
		Client: records.ClientRef{
			IP: strings.TrimSpace(activity.IPAddress),
		},
		Envelope: map[string]any{
			"application_name": applicationName,
			"customer_id":      strings.TrimSpace(activity.ID.CustomerID),
			"event_type":       strings.TrimSpace(activity.EventType()),
		},
		Raw: raw,
	}, nil
}

func googleWorkspaceActivityTargets(activity WorkspaceActivity) []records.TargetRef {
	targets := make([]records.TargetRef, 0, 2)
	actorID := strings.TrimSpace(activity.Actor.ProfileID)
	actorEmail := strings.ToLower(strings.TrimSpace(activity.Actor.Email))
	if actorID != "" || actorEmail != "" {
		targets = append(targets, records.TargetRef{
			Kind:  "google_workspace_user",
			ID:    actorID,
			Email: actorEmail,
			Role:  "actor",
		})
	}

	seenApps := make(map[string]struct{}, len(activity.Events))
	for _, event := range activity.Events {
		clientID, clientName, _ := discoverySourceFromActivityEvent(event)
		if clientID == "" && clientName == "" {
			continue
		}
		key := clientID + "\x00" + clientName
		if _, dup := seenApps[key]; dup {
			continue
		}
		seenApps[key] = struct{}{}
		targets = append(targets, records.TargetRef{
			Kind: "google_workspace_app",
			ID:   clientID,
			Name: clientName,
			Role: "resource",
		})
	}
	return targets
}

func googleWorkspaceActivityOutcome(activity WorkspaceActivity) records.Outcome {
	hasSuccess := false
	for _, event := range activity.Events {
		switch googleWorkspaceActivityEventOutcome(event) {
		case records.OutcomeFailure:
			return records.OutcomeFailure
		case records.OutcomeSuccess:
			hasSuccess = true
		}
	}
	if hasSuccess {
		return records.OutcomeSuccess
	}
	return records.OutcomeUnknown
}

func googleWorkspaceActivityEventOutcome(event WorkspaceActivityEvent) records.Outcome {
	eventName := strings.ToLower(strings.TrimSpace(event.Name))
	eventType := strings.ToLower(strings.TrimSpace(event.Type))
	combined := strings.TrimSpace(eventName + " " + eventType)
	switch {
	case strings.Contains(combined, "fail"),
		strings.Contains(combined, "denied"),
		strings.Contains(combined, "error"),
		strings.Contains(combined, "blocked"),
		strings.Contains(combined, "reject"),
		strings.Contains(eventName, "suspicious"):
		return records.OutcomeFailure
	case eventName == "login_success",
		strings.Contains(combined, "success"):
		return records.OutcomeSuccess
	default:
		return records.OutcomeUnknown
	}
}

func googleWorkspaceActivityRawMap(activity WorkspaceActivity) (map[string]any, error) {
	raw := map[string]any{}
	if len(activity.RawJSON) > 0 {
		if err := json.Unmarshal(activity.RawJSON, &raw); err != nil {
			return nil, fmt.Errorf("decode Google Workspace Reports activity %s: %w", googleWorkspaceActivityProviderID(activity), err)
		}
		return raw, nil
	}
	b, err := json.Marshal(activity)
	if err != nil {
		return nil, fmt.Errorf("encode Google Workspace Reports activity %s: %w", googleWorkspaceActivityProviderID(activity), err)
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return nil, fmt.Errorf("decode Google Workspace Reports activity %s: %w", googleWorkspaceActivityProviderID(activity), err)
	}
	return raw, nil
}

func googleWorkspaceActivityOccurredAt(activity WorkspaceActivity) (time.Time, error) {
	rawTime := strings.TrimSpace(activity.ID.Time)
	if rawTime == "" {
		return time.Time{}, fmt.Errorf("google workspace Reports activity %s is missing activity time", googleWorkspaceActivityProviderID(activity))
	}
	occurredAt, err := time.Parse(time.RFC3339Nano, rawTime)
	if err != nil {
		return time.Time{}, fmt.Errorf("parse google workspace Reports activity time %q: %w", rawTime, err)
	}
	return occurredAt.UTC(), nil
}

func googleWorkspaceActivityProviderID(activity WorkspaceActivity) string {
	parts := []string{
		strings.TrimSpace(activity.ID.UniqueQualifier),
		strings.TrimSpace(activity.ID.Time),
		strings.TrimSpace(activity.ID.ApplicationName),
		strings.TrimSpace(activity.EventName()),
		strings.TrimSpace(activity.Actor.ProfileID),
		strings.ToLower(strings.TrimSpace(activity.Actor.Email)),
	}
	nonEmpty := make([]string, 0, len(parts))
	for _, part := range parts {
		if part != "" {
			nonEmpty = append(nonEmpty, part)
		}
	}
	if len(nonEmpty) == 0 {
		return ""
	}
	return strings.Join(nonEmpty, ":")
}

func googleWorkspaceActivityDedupeKey(activity WorkspaceActivity, providerEventID string) string {
	if strings.TrimSpace(providerEventID) != "" {
		return "provider:" + strings.TrimSpace(providerEventID)
	}
	raw := activity.RawJSON
	if len(raw) == 0 {
		raw = registry.MarshalJSON(activity)
	}
	sum := sha256.Sum256(raw)
	return "hash:" + hex.EncodeToString(sum[:])
}
