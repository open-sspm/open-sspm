package findings

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/open-sspm/open-sspm/internal/db"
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
	_, err := w.WriteBatch(ctx, []FindingResult{result}, false)
	return err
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
		outputs = append(outputs, db.MustJSON(r.Output))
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
			params.FirstSeenAts[i] = db.OptionalTimestamptz(r.EvaluatedAt)
			params.LastSeenAts[i] = db.OptionalTimestamptz(r.EvaluatedAt)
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
	if strings.TrimSpace(result.Source.Kind) == "" || strings.TrimSpace(result.Source.Name) == "" {
		return errors.New("finding source kind and name are required")
	}
	if strings.TrimSpace(result.Policy.BundleID) == "" || strings.TrimSpace(result.Policy.ID) == "" {
		return errors.New("finding policy bundle and policy id are required")
	}
	return nil
}

func resolvedAt(result FindingResult) pgtype.Timestamptz {
	if result.Status == StatusResolved {
		return db.OptionalTimestamptz(result.EvaluatedAt)
	}
	return pgtype.Timestamptz{}
}

func eventReceivedAt(ref *EventRef) pgtype.Timestamptz {
	if ref == nil || !ref.Valid {
		return pgtype.Timestamptz{}
	}
	return db.OptionalTimestamptz(ref.ReceivedAt)
}

func eventID(ref *EventRef) pgtype.UUID {
	if ref == nil || !ref.Valid {
		return pgtype.UUID{}
	}
	return pgtype.UUID{Bytes: ref.ID, Valid: true}
}
