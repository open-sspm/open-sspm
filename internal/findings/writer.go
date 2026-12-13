package findings

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

type Writer struct {
	q *gen.Queries
}

var ErrInvalidResult = errors.New("invalid finding result")

func NewWriter(q *gen.Queries) *Writer {
	return &Writer{q: q}
}

func (w *Writer) Write(ctx context.Context, result FindingResult) error {
	if w == nil || w.q == nil {
		return errors.New("findings writer is not configured")
	}
	result = normalizeResult(result)
	if err := validateResult(result); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidResult, err)
	}

	outputJSON := mustJSON(result.Output)
	row, err := w.q.UpsertFinding(ctx, gen.UpsertFindingParams{
		FindingKey:          result.Key,
		Status:              string(result.Status),
		BaseSeverity:        result.BaseSeverity,
		EffectiveSeverity:   result.EffectiveSeverity,
		SeveritySource:      string(result.SeveritySource),
		Title:               result.Title,
		Summary:             result.Summary,
		Evidence:            result.Evidence,
		Remediation:         result.Remediation,
		SourceKind:          normalize(result.Source.Kind),
		SourceName:          strings.TrimSpace(result.Source.Name),
		ScopeKind:           normalize(result.Scope.Kind),
		ScopeSourceKind:     normalize(result.Scope.SourceKind),
		ScopeSourceName:     strings.TrimSpace(result.Scope.SourceName),
		EntityKind:          normalize(result.Entity.Kind),
		EntityID:            strings.TrimSpace(result.Entity.ID),
		EntityName:          strings.TrimSpace(result.Entity.Name),
		ResourceKind:        normalize(result.Resource.Kind),
		ResourceID:          strings.TrimSpace(result.Resource.ID),
		ResourceName:        strings.TrimSpace(result.Resource.Name),
		PolicyBundleID:      strings.TrimSpace(result.Policy.BundleID),
		PolicyBundleVersion: strings.TrimSpace(result.Policy.BundleVersion),
		PolicyID:            strings.TrimSpace(result.Policy.ID),
		PolicyTitle:         strings.TrimSpace(result.Policy.Title),
		RuleID:              pgTextPtr(result.Policy.RuleID),
		RulesetID:           pgTextPtr(result.Policy.RulesetID),
		EventReceivedAt:     eventReceivedAt(result.EventRef),
		EventID:             eventID(result.EventRef),
		FirstSeenAt:         pgTimestamptz(result.EvaluatedAt),
		LastSeenAt:          pgTimestamptz(result.EvaluatedAt),
		ResolvedAt:          resolvedAt(result),
		SuppressedUntil:     pgtype.Timestamptz{},
		SuppressionReason:   "",
		SuppressedBy:        "",
		SuppressedAt:        pgtype.Timestamptz{},
		Output:              outputJSON,
	})
	if err != nil {
		return fmt.Errorf("upsert finding: %w", err)
	}

	previousStatus := strings.TrimSpace(row.PreviousStatus)
	if previousStatus == strings.TrimSpace(row.Status) {
		return nil
	}

	eventType := lifecycleEventType(row.Status)
	return w.q.InsertFindingEvent(ctx, gen.InsertFindingEventParams{
		FindingKey:            row.FindingKey,
		EventKey:              eventKey(result, eventType),
		EventType:             eventType,
		OccurredAt:            pgTimestamptz(result.EvaluatedAt),
		ActorKind:             "evaluator",
		ActorID:               strings.TrimSpace(result.Policy.BundleID),
		Message:               result.Summary,
		OldStatus:             previousStatus,
		NewStatus:             row.Status,
		OldSeverity:           strings.TrimSpace(row.PreviousEffectiveSeverity),
		NewSeverity:           row.EffectiveSeverity,
		SourceEventReceivedAt: eventReceivedAt(result.EventRef),
		SourceEventID:         eventID(result.EventRef),
		EvaluationRunID:       pgInt8Ptr(result.SyncRunID),
		SyncRunID:             pgInt8Ptr(result.SyncRunID),
		PolicyControlID:       pgtype.Int8{},
		Payload:               outputJSON,
	})
}

// WriteBatch atomically upserts a batch of findings and records lifecycle
// transition events in a single PostgreSQL statement per chunk. Invalid results
// are skipped when skipInvalid is true; otherwise ErrInvalidResult is returned.
func (w *Writer) WriteBatch(ctx context.Context, results []FindingResult, skipInvalid bool) (int, error) {
	if w == nil || w.q == nil {
		return 0, errors.New("findings writer is not configured")
	}
	if len(results) == 0 {
		return 0, nil
	}

	normalized := make([]FindingResult, 0, len(results))
	outputs := make([][]byte, 0, len(results))
	for _, r := range results {
		r = normalizeResult(r)
		if err := validateResult(r); err != nil {
			if skipInvalid {
				continue
			}
			return 0, fmt.Errorf("%w: %w", ErrInvalidResult, err)
		}
		normalized = append(normalized, r)
		outputs = append(outputs, mustJSON(r.Output))
	}
	if len(normalized) == 0 {
		return 0, nil
	}

	const chunkSize = 500
	for start := 0; start < len(normalized); start += chunkSize {
		end := min(start+chunkSize, len(normalized))
		chunk := normalized[start:end]
		chunkOutputs := outputs[start:end]
		n := len(chunk)

		params := gen.UpsertFindingsWithEventsBulkParams{
			FindingKeys:          make([]string, n),
			Statuses:             make([]string, n),
			BaseSeverities:       make([]string, n),
			EffectiveSeverities:  make([]string, n),
			SeveritySources:      make([]string, n),
			Titles:               make([]string, n),
			Summaries:            make([]string, n),
			Evidences:            make([]string, n),
			Remediations:         make([]string, n),
			SourceKinds:          make([]string, n),
			SourceNames:          make([]string, n),
			ScopeKinds:           make([]string, n),
			ScopeSourceKinds:     make([]string, n),
			ScopeSourceNames:     make([]string, n),
			EntityKinds:          make([]string, n),
			EntityIds:            make([]string, n),
			EntityNames:          make([]string, n),
			ResourceKinds:        make([]string, n),
			ResourceIds:          make([]string, n),
			ResourceNames:        make([]string, n),
			PolicyBundleIds:      make([]string, n),
			PolicyBundleVersions: make([]string, n),
			PolicyIds:            make([]string, n),
			PolicyTitles:         make([]string, n),
			RuleIds:              make([]string, n),
			RulesetIds:           make([]string, n),
			EventReceivedAts:     make([]pgtype.Timestamptz, n),
			EventIds:             make([]pgtype.UUID, n),
			FirstSeenAts:         make([]pgtype.Timestamptz, n),
			LastSeenAts:          make([]pgtype.Timestamptz, n),
			ResolvedAts:          make([]pgtype.Timestamptz, n),
			EvaluatedAtKeys:      make([]string, n),
			SyncRunIds:           make([]int64, n),
			Outputs:              chunkOutputs,
		}
		for i, r := range chunk {
			params.FindingKeys[i] = r.Key
			params.Statuses[i] = string(r.Status)
			params.BaseSeverities[i] = r.BaseSeverity
			params.EffectiveSeverities[i] = r.EffectiveSeverity
			params.SeveritySources[i] = string(r.SeveritySource)
			params.Titles[i] = r.Title
			params.Summaries[i] = r.Summary
			params.Evidences[i] = r.Evidence
			params.Remediations[i] = r.Remediation
			params.SourceKinds[i] = normalize(r.Source.Kind)
			params.SourceNames[i] = strings.TrimSpace(r.Source.Name)
			params.ScopeKinds[i] = normalize(r.Scope.Kind)
			params.ScopeSourceKinds[i] = normalize(r.Scope.SourceKind)
			params.ScopeSourceNames[i] = strings.TrimSpace(r.Scope.SourceName)
			params.EntityKinds[i] = normalize(r.Entity.Kind)
			params.EntityIds[i] = strings.TrimSpace(r.Entity.ID)
			params.EntityNames[i] = strings.TrimSpace(r.Entity.Name)
			params.ResourceKinds[i] = normalize(r.Resource.Kind)
			params.ResourceIds[i] = strings.TrimSpace(r.Resource.ID)
			params.ResourceNames[i] = strings.TrimSpace(r.Resource.Name)
			params.PolicyBundleIds[i] = strings.TrimSpace(r.Policy.BundleID)
			params.PolicyBundleVersions[i] = strings.TrimSpace(r.Policy.BundleVersion)
			params.PolicyIds[i] = strings.TrimSpace(r.Policy.ID)
			params.PolicyTitles[i] = strings.TrimSpace(r.Policy.Title)
			params.RuleIds[i] = strings.TrimSpace(r.Policy.RuleID)
			params.RulesetIds[i] = strings.TrimSpace(r.Policy.RulesetID)
			params.EventReceivedAts[i] = eventReceivedAt(r.EventRef)
			params.EventIds[i] = eventID(r.EventRef)
			params.FirstSeenAts[i] = pgTimestamptz(r.EvaluatedAt)
			params.LastSeenAts[i] = pgTimestamptz(r.EvaluatedAt)
			params.ResolvedAts[i] = resolvedAt(r)
			params.EvaluatedAtKeys[i] = r.EvaluatedAt.Format(time.RFC3339Nano)
			if r.SyncRunID != nil {
				params.SyncRunIds[i] = *r.SyncRunID
			}
		}

		if err := w.q.UpsertFindingsWithEventsBulk(ctx, params); err != nil {
			return 0, fmt.Errorf("upsert findings bulk: %w", err)
		}
	}

	return len(normalized), nil
}

func normalizeResult(result FindingResult) FindingResult {
	if strings.TrimSpace(result.Key) == "" {
		result.Key = BuildKey(result)
	}
	if result.Status == "" {
		result.Status = StatusOpen
	}
	if result.SeveritySource == "" {
		result.SeveritySource = SeveritySourcePolicy
	}
	result.BaseSeverity = strings.TrimSpace(result.BaseSeverity)
	if strings.TrimSpace(result.EffectiveSeverity) == "" {
		result.EffectiveSeverity = result.BaseSeverity
	}
	if result.EvaluatedAt.IsZero() {
		result.EvaluatedAt = time.Now()
	}
	result.EvaluatedAt = result.EvaluatedAt.UTC()
	if result.Output == nil {
		result.Output = map[string]any{}
	}
	return result
}

func validateResult(result FindingResult) error {
	if strings.TrimSpace(result.Key) == "" {
		return errors.New("finding key is required")
	}
	if strings.TrimSpace(result.Source.Kind) == "" || strings.TrimSpace(result.Source.Name) == "" {
		return errors.New("finding source kind and name are required")
	}
	if strings.TrimSpace(result.Policy.BundleID) == "" || strings.TrimSpace(result.Policy.ID) == "" {
		return errors.New("finding policy bundle and policy id are required")
	}
	return nil
}

func lifecycleEventType(status string) string {
	switch Status(strings.TrimSpace(status)) {
	case StatusResolved:
		return "resolved"
	case StatusSuppressed:
		return "suppressed"
	default:
		return "opened"
	}
}

func eventKey(result FindingResult, eventType string) string {
	return strings.Join([]string{
		result.Key,
		eventType,
		result.EvaluatedAt.Format(time.RFC3339Nano),
	}, ":")
}

func resolvedAt(result FindingResult) pgtype.Timestamptz {
	if result.Status == StatusResolved {
		return pgTimestamptz(result.EvaluatedAt)
	}
	return pgtype.Timestamptz{}
}

func pgTextPtr(value string) pgtype.Text {
	value = strings.TrimSpace(value)
	return pgtype.Text{String: value, Valid: value != ""}
}

func pgInt8Ptr(value *int64) pgtype.Int8 {
	if value == nil || *value == 0 {
		return pgtype.Int8{}
	}
	return pgtype.Int8{Int64: *value, Valid: true}
}

func pgTimestamptz(value time.Time) pgtype.Timestamptz {
	if value.IsZero() {
		return pgtype.Timestamptz{}
	}
	return pgtype.Timestamptz{Time: value.UTC(), Valid: true}
}

func eventReceivedAt(ref *EventRef) pgtype.Timestamptz {
	if ref == nil || !ref.Valid {
		return pgtype.Timestamptz{}
	}
	return pgTimestamptz(ref.ReceivedAt)
}

func eventID(ref *EventRef) pgtype.UUID {
	if ref == nil || !ref.Valid {
		return pgtype.UUID{}
	}
	return pgtype.UUID{Bytes: ref.ID, Valid: true}
}

func mustJSON(value any) []byte {
	if value == nil {
		return []byte("{}")
	}
	b, err := json.Marshal(value)
	if err != nil || len(b) == 0 {
		return []byte("{}")
	}
	return b
}
