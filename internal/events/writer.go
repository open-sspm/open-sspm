package events

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/records"
)

type Beginner interface {
	Begin(context.Context) (pgx.Tx, error)
}

type Writer struct {
	db Beginner
}

type WriteOptions struct {
	IngestID   *int64
	ReceivedAt time.Time
}

type WriteResult struct {
	EventID    uuid.UUID
	ReceivedAt time.Time
	Inserted   bool
}

func NewWriter(db Beginner) *Writer {
	return &Writer{db: db}
}

const eventWriteBatchSize = 500

func (w *Writer) WriteEvents(ctx context.Context, input []records.EventRecord, opts WriteOptions) ([]WriteResult, error) {
	if w == nil || w.db == nil {
		return nil, errors.New("event writer is not configured")
	}
	if len(input) == 0 {
		return nil, nil
	}
	if len(input) == 1 {
		res, err := w.WriteEvent(ctx, input[0], opts)
		if err != nil {
			return nil, err
		}
		return []WriteResult{res}, nil
	}

	results := make([]WriteResult, len(input))
	for start := 0; start < len(input); start += eventWriteBatchSize {
		end := min(start+eventWriteBatchSize, len(input))
		chunk := input[start:end]
		chunkResults, err := w.writeEventsChunk(ctx, chunk, opts)
		if err != nil {
			return nil, err
		}
		copy(results[start:end], chunkResults)
	}
	return results, nil
}

func (w *Writer) writeEventsChunk(ctx context.Context, chunk []records.EventRecord, opts WriteOptions) ([]WriteResult, error) {
	n := len(chunk)
	normalized := make([]normalizedEventRecord, n)
	eventIDs := make([]uuid.UUID, n)
	dedupeHashes := make([][]byte, n)

	sourceKinds := make([]string, n)
	sourceIDs := make([]int64, n)
	sourceNames := make([]string, n)
	dedupeKeys := make([]string, n)
	receivedAts := make([]pgtype.Timestamptz, n)
	pgEventIDs := make([]pgtype.UUID, n)

	for i, record := range chunk {
		norm, err := normalizeEventRecord(record, opts)
		if err != nil {
			return nil, err
		}
		id, err := uuid.NewV7()
		if err != nil {
			return nil, fmt.Errorf("generate event id: %w", err)
		}
		hash := EventDedupeHash(norm.Source, norm.DedupeKeyValue)
		normalized[i] = norm
		eventIDs[i] = id
		dedupeHashes[i] = hash

		sourceKinds[i] = norm.SourceKind()
		if norm.Source.ID != nil {
			sourceIDs[i] = *norm.Source.ID
		}
		sourceNames[i] = norm.SourceName()
		dedupeKeys[i] = norm.DedupeKeyValue
		receivedAts[i] = pgTimestamptz(norm.ReceivedAt)
		pgEventIDs[i] = pgUUID(id)
	}

	tx, err := w.db.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin batch event write: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	q := gen.New(tx)
	dedupeRows, err := q.InsertEventDedupeKeysBulk(ctx, gen.InsertEventDedupeKeysBulkParams{
		SourceKinds:      sourceKinds,
		SourceIds:        sourceIDs,
		SourceNames:      sourceNames,
		DedupeHashes:     dedupeHashes,
		DedupeKeys:       dedupeKeys,
		EventReceivedAts: receivedAts,
		EventIds:         pgEventIDs,
	})
	if err != nil {
		return nil, fmt.Errorf("insert event dedupe keys bulk: %w", err)
	}
	if len(dedupeRows) != n {
		return nil, fmt.Errorf("insert event dedupe keys bulk: got %d rows, want %d", len(dedupeRows), n)
	}

	results := make([]WriteResult, n)
	insertedIndices := make([]int, 0, n)
	for _, row := range dedupeRows {
		idx := int(row.Ord) - 1
		if idx < 0 || idx >= n {
			continue
		}
		results[idx] = WriteResult{
			EventID:    uuidFromPG(row.EventID),
			ReceivedAt: timeFromPG(row.EventReceivedAt),
			Inserted:   row.Inserted,
		}
		if row.Inserted {
			insertedIndices = append(insertedIndices, idx)
		}
	}

	if len(insertedIndices) > 0 {
		m := len(insertedIndices)
		evParams := gen.InsertEventsBulkParams{
			Ids:               make([]pgtype.UUID, 0, m),
			ReceivedAts:       make([]pgtype.Timestamptz, 0, m),
			OccurredAts:       make([]pgtype.Timestamptz, 0, m),
			ObservedAts:       make([]pgtype.Timestamptz, 0, m),
			IngestIds:         make([]int64, 0, m),
			SourceKinds:       make([]string, 0, m),
			SourceIds:         make([]int64, 0, m),
			SourceNames:       make([]string, 0, m),
			Channels:          make([]string, 0, m),
			ProviderEventIds:  make([]string, 0, m),
			DedupeKeys:        make([]string, 0, m),
			DedupeHashes:      make([][]byte, 0, m),
			EventTypes:        make([]string, 0, m),
			Categories:        make([]string, 0, m),
			Actions:           make([]string, 0, m),
			Severities:        make([]int16, 0, m),
			ActorKinds:        make([]string, 0, m),
			ActorIds:          make([]string, 0, m),
			ActorEmails:       make([]string, 0, m),
			ActorDisplayNames: make([]string, 0, m),
			TargetKinds:       make([]string, 0, m),
			TargetIds:         make([]string, 0, m),
			TargetNames:       make([]string, 0, m),
			TargetRefs:        make([][]byte, 0, m),
			Outcomes:          make([]string, 0, m),
			IpTexts:           make([]string, 0, m),
			UserAgents:        make([]string, 0, m),
			IdentityIds:       make([]int64, 0, m),
			SaasAppIds:        make([]int64, 0, m),
			Envelopes:         make([][]byte, 0, m),
			Raws:              make([][]byte, 0, m),
			TraceIds:          make([]string, 0, m),
		}
		targetParams := gen.InsertEventTargetsBulkParams{}
		evalParams := gen.EnqueueEventEvaluationsBulkParams{
			EventReceivedAts: make([]pgtype.Timestamptz, 0, m),
			EventIds:         make([]pgtype.UUID, 0, m),
		}

		var ingestIDVal int64
		if opts.IngestID != nil {
			ingestIDVal = *opts.IngestID
		}

		for _, idx := range insertedIndices {
			rec := normalized[idx]
			evID := pgEventIDs[idx]
			recvAt := receivedAts[idx]
			primaryTarget := records.TargetRef{}
			if rec.PrimaryTarget != nil {
				primaryTarget = *rec.PrimaryTarget
			}
			var srcIDVal, identIDVal, appIDVal int64
			if rec.Source.ID != nil {
				srcIDVal = *rec.Source.ID
			}
			if rec.IdentityID != nil {
				identIDVal = *rec.IdentityID
			}
			if rec.SaaSAppID != nil {
				appIDVal = *rec.SaaSAppID
			}
			ipText := ""
			if addr := optionalAddr(rec.Client.IP); addr != nil {
				ipText = addr.String()
			}

			evParams.Ids = append(evParams.Ids, evID)
			evParams.ReceivedAts = append(evParams.ReceivedAts, recvAt)
			evParams.OccurredAts = append(evParams.OccurredAts, pgTimestamptz(rec.OccurredAt))
			evParams.ObservedAts = append(evParams.ObservedAts, pgOptionalTimestamptz(rec.ObservedAt))
			evParams.IngestIds = append(evParams.IngestIds, ingestIDVal)
			evParams.SourceKinds = append(evParams.SourceKinds, rec.SourceKind())
			evParams.SourceIds = append(evParams.SourceIds, srcIDVal)
			evParams.SourceNames = append(evParams.SourceNames, rec.SourceName())
			evParams.Channels = append(evParams.Channels, rec.Channel)
			evParams.ProviderEventIds = append(evParams.ProviderEventIds, rec.ProviderEventID)
			evParams.DedupeKeys = append(evParams.DedupeKeys, rec.DedupeKeyValue)
			evParams.DedupeHashes = append(evParams.DedupeHashes, dedupeHashes[idx])
			evParams.EventTypes = append(evParams.EventTypes, rec.EventType)
			evParams.Categories = append(evParams.Categories, rec.Category)
			evParams.Actions = append(evParams.Actions, rec.Action)
			evParams.Severities = append(evParams.Severities, rec.Severity)
			evParams.ActorKinds = append(evParams.ActorKinds, strings.TrimSpace(rec.Actor.Kind))
			evParams.ActorIds = append(evParams.ActorIds, strings.TrimSpace(rec.Actor.ID))
			evParams.ActorEmails = append(evParams.ActorEmails, strings.TrimSpace(rec.Actor.Email))
			evParams.ActorDisplayNames = append(evParams.ActorDisplayNames, strings.TrimSpace(rec.Actor.DisplayName))
			evParams.TargetKinds = append(evParams.TargetKinds, strings.TrimSpace(primaryTarget.Kind))
			evParams.TargetIds = append(evParams.TargetIds, strings.TrimSpace(primaryTarget.ID))
			evParams.TargetNames = append(evParams.TargetNames, strings.TrimSpace(primaryTarget.Name))
			evParams.TargetRefs = append(evParams.TargetRefs, mustJSON(primaryTarget))
			evParams.Outcomes = append(evParams.Outcomes, string(rec.Outcome))
			evParams.IpTexts = append(evParams.IpTexts, ipText)
			evParams.UserAgents = append(evParams.UserAgents, strings.TrimSpace(rec.Client.UserAgent))
			evParams.IdentityIds = append(evParams.IdentityIds, identIDVal)
			evParams.SaasAppIds = append(evParams.SaasAppIds, appIDVal)
			evParams.Envelopes = append(evParams.Envelopes, mustJSON(rec.Envelope))
			evParams.Raws = append(evParams.Raws, mustJSON(rec.Raw))
			evParams.TraceIds = append(evParams.TraceIds, rec.TraceID)

			evalParams.EventReceivedAts = append(evalParams.EventReceivedAts, recvAt)
			evalParams.EventIds = append(evalParams.EventIds, evID)

			for ord, target := range rec.Targets {
				role := strings.TrimSpace(target.Role)
				if role == "" {
					role = "target"
				}
				var tIdentID, tAppID int64
				if target.IdentityID != nil {
					tIdentID = *target.IdentityID
				}
				if target.SaaSAppID != nil {
					tAppID = *target.SaaSAppID
				}
				targetParams.EventReceivedAts = append(targetParams.EventReceivedAts, recvAt)
				targetParams.EventIds = append(targetParams.EventIds, evID)
				targetParams.Ordinals = append(targetParams.Ordinals, int32(ord))
				targetParams.Roles = append(targetParams.Roles, role)
				targetParams.TargetKinds = append(targetParams.TargetKinds, strings.TrimSpace(target.Kind))
				targetParams.TargetIds = append(targetParams.TargetIds, strings.TrimSpace(target.ID))
				targetParams.TargetNames = append(targetParams.TargetNames, strings.TrimSpace(target.Name))
				targetParams.TargetEmails = append(targetParams.TargetEmails, strings.TrimSpace(target.Email))
				targetParams.IdentityIds = append(targetParams.IdentityIds, tIdentID)
				targetParams.SaasAppIds = append(targetParams.SaasAppIds, tAppID)
				targetParams.Envelopes = append(targetParams.Envelopes, mustJSON(target.Envelope))
			}
		}

		if err := q.InsertEventsBulk(ctx, evParams); err != nil {
			return nil, fmt.Errorf("insert events bulk: %w", err)
		}
		if len(targetParams.EventIds) > 0 {
			if err := q.InsertEventTargetsBulk(ctx, targetParams); err != nil {
				return nil, fmt.Errorf("insert event targets bulk: %w", err)
			}
		}
		if err := q.EnqueueEventEvaluationsBulk(ctx, evalParams); err != nil {
			return nil, fmt.Errorf("enqueue event evaluations bulk: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit batch event write: %w", err)
	}
	return results, nil
}

func (w *Writer) WriteEvent(ctx context.Context, record records.EventRecord, opts WriteOptions) (WriteResult, error) {
	if w == nil || w.db == nil {
		return WriteResult{}, errors.New("event writer is not configured")
	}
	normalized, err := normalizeEventRecord(record, opts)
	if err != nil {
		return WriteResult{}, err
	}

	eventID, err := uuid.NewV7()
	if err != nil {
		return WriteResult{}, fmt.Errorf("generate event id: %w", err)
	}
	dedupeHash := EventDedupeHash(normalized.Source, normalized.DedupeKeyValue)

	tx, err := w.db.Begin(ctx)
	if err != nil {
		return WriteResult{}, fmt.Errorf("begin event write: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	q := gen.New(tx)
	dedupe, err := q.InsertEventDedupeKey(ctx, gen.InsertEventDedupeKeyParams{
		SourceKind:      normalized.SourceKind(),
		SourceID:        pgInt8Ptr(normalized.Source.ID),
		SourceName:      normalized.SourceName(),
		DedupeHash:      dedupeHash,
		DedupeKey:       normalized.DedupeKeyValue,
		EventReceivedAt: pgTimestamptz(normalized.ReceivedAt),
		EventID:         pgUUID(eventID),
	})
	if err != nil {
		return WriteResult{}, fmt.Errorf("insert event dedupe key: %w", err)
	}
	if !dedupe.Inserted {
		if err := tx.Commit(ctx); err != nil {
			return WriteResult{}, fmt.Errorf("commit duplicate event write: %w", err)
		}
		return WriteResult{EventID: uuidFromPG(dedupe.EventID), ReceivedAt: timeFromPG(dedupe.EventReceivedAt), Inserted: false}, nil
	}

	if err := q.InsertEvent(ctx, insertEventParams(eventID, dedupeHash, normalized, opts)); err != nil {
		return WriteResult{}, fmt.Errorf("insert event: %w", err)
	}
	for idx, target := range normalized.Targets {
		if err := q.InsertEventTarget(ctx, insertTargetParams(eventID, normalized.ReceivedAt, idx, target)); err != nil {
			return WriteResult{}, fmt.Errorf("insert event target %d: %w", idx, err)
		}
	}
	if err := q.EnqueueEventEvaluation(ctx, gen.EnqueueEventEvaluationParams{
		EventReceivedAt: pgTimestamptz(normalized.ReceivedAt),
		EventID:         pgUUID(eventID),
	}); err != nil {
		return WriteResult{}, fmt.Errorf("enqueue event evaluation: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return WriteResult{}, fmt.Errorf("commit event write: %w", err)
	}
	return WriteResult{EventID: eventID, ReceivedAt: normalized.ReceivedAt, Inserted: true}, nil
}

type normalizedEventRecord struct {
	records.EventRecord
	ReceivedAt time.Time
}

func normalizeEventRecord(record records.EventRecord, opts WriteOptions) (normalizedEventRecord, error) {
	record.Source.Kind = strings.ToLower(strings.TrimSpace(record.Source.Kind))
	record.Source.Name = strings.TrimSpace(record.Source.Name)
	record.Channel = strings.TrimSpace(record.Channel)
	record.ProviderEventID = strings.TrimSpace(record.ProviderEventID)
	record.DedupeKeyValue = strings.TrimSpace(record.DedupeKeyValue)
	record.EventType = strings.TrimSpace(record.EventType)
	record.Category = strings.TrimSpace(record.Category)
	record.Action = strings.TrimSpace(record.Action)
	record.TraceID = strings.TrimSpace(record.TraceID)
	if record.Source.Kind == "" {
		return normalizedEventRecord{}, errors.New("event source kind is required")
	}
	if record.Source.Name == "" {
		return normalizedEventRecord{}, errors.New("event source name is required")
	}
	if record.Channel == "" {
		return normalizedEventRecord{}, errors.New("event channel is required")
	}
	if record.DedupeKeyValue == "" {
		return normalizedEventRecord{}, errors.New("event dedupe key is required")
	}
	if record.EventType == "" {
		return normalizedEventRecord{}, errors.New("event type is required")
	}
	if record.Category == "" {
		return normalizedEventRecord{}, errors.New("event category is required")
	}
	if record.Raw == nil {
		return normalizedEventRecord{}, errors.New("event raw payload is required")
	}

	receivedAt := opts.ReceivedAt
	if receivedAt.IsZero() {
		receivedAt = time.Now()
	}
	receivedAt = receivedAt.UTC()
	if record.OccurredAt.IsZero() {
		if !record.ObservedAt.IsZero() {
			record.OccurredAt = record.ObservedAt
		} else {
			record.OccurredAt = receivedAt
		}
	}
	record.OccurredAt = record.OccurredAt.UTC()
	if !record.ObservedAt.IsZero() {
		record.ObservedAt = record.ObservedAt.UTC()
	}
	if record.Envelope == nil {
		record.Envelope = map[string]any{}
	}

	targets := make([]records.TargetRef, 0, len(record.Targets)+1)
	if record.PrimaryTarget != nil {
		primary := normalizeTarget(*record.PrimaryTarget)
		record.PrimaryTarget = &primary
		targets = append(targets, primary)
	}
	for _, target := range record.Targets {
		targets = append(targets, normalizeTarget(target))
	}
	if record.PrimaryTarget == nil && len(targets) > 0 {
		record.PrimaryTarget = &targets[0]
	}
	record.Targets = targets

	return normalizedEventRecord{EventRecord: record, ReceivedAt: receivedAt}, nil
}

func insertEventParams(eventID uuid.UUID, dedupeHash []byte, record normalizedEventRecord, opts WriteOptions) gen.InsertEventParams {
	primaryTarget := records.TargetRef{}
	if record.PrimaryTarget != nil {
		primaryTarget = *record.PrimaryTarget
	}
	return gen.InsertEventParams{
		ID:               pgUUID(eventID),
		ReceivedAt:       pgTimestamptz(record.ReceivedAt),
		OccurredAt:       pgTimestamptz(record.OccurredAt),
		ObservedAt:       pgOptionalTimestamptz(record.ObservedAt),
		IngestID:         pgInt8Ptr(opts.IngestID),
		SourceKind:       record.SourceKind(),
		SourceID:         pgInt8Ptr(record.Source.ID),
		SourceName:       record.SourceName(),
		Channel:          record.Channel,
		ProviderEventID:  record.ProviderEventID,
		DedupeKey:        record.DedupeKeyValue,
		DedupeHash:       dedupeHash,
		EventType:        record.EventType,
		Category:         record.Category,
		Action:           record.Action,
		Severity:         record.Severity,
		ActorKind:        strings.TrimSpace(record.Actor.Kind),
		ActorID:          strings.TrimSpace(record.Actor.ID),
		ActorEmail:       strings.TrimSpace(record.Actor.Email),
		ActorDisplayName: strings.TrimSpace(record.Actor.DisplayName),
		TargetKind:       strings.TrimSpace(primaryTarget.Kind),
		TargetID:         strings.TrimSpace(primaryTarget.ID),
		TargetName:       strings.TrimSpace(primaryTarget.Name),
		TargetRef:        mustJSON(primaryTarget),
		Outcome:          string(record.Outcome),
		Ip:               optionalAddr(record.Client.IP),
		UserAgent:        strings.TrimSpace(record.Client.UserAgent),
		IdentityID:       pgInt8Ptr(record.IdentityID),
		SaasAppID:        pgInt8Ptr(record.SaaSAppID),
		Envelope:         mustJSON(record.Envelope),
		Raw:              mustJSON(record.Raw),
		TraceID:          record.TraceID,
	}
}

func insertTargetParams(eventID uuid.UUID, receivedAt time.Time, idx int, target records.TargetRef) gen.InsertEventTargetParams {
	role := strings.TrimSpace(target.Role)
	if role == "" {
		role = "target"
	}
	return gen.InsertEventTargetParams{
		EventReceivedAt: pgTimestamptz(receivedAt),
		EventID:         pgUUID(eventID),
		Ordinal:         int32(idx),
		Role:            role,
		TargetKind:      strings.TrimSpace(target.Kind),
		TargetID:        strings.TrimSpace(target.ID),
		TargetName:      strings.TrimSpace(target.Name),
		TargetEmail:     strings.TrimSpace(target.Email),
		IdentityID:      pgInt8Ptr(target.IdentityID),
		SaasAppID:       pgInt8Ptr(target.SaaSAppID),
		Envelope:        mustJSON(target.Envelope),
	}
}

func normalizeTarget(target records.TargetRef) records.TargetRef {
	target.Kind = strings.TrimSpace(target.Kind)
	target.ID = strings.TrimSpace(target.ID)
	target.Name = strings.TrimSpace(target.Name)
	target.Email = strings.TrimSpace(target.Email)
	target.Role = strings.TrimSpace(target.Role)
	if target.Envelope == nil {
		target.Envelope = map[string]any{}
	}
	return target
}

func EventDedupeHash(source records.SourceRef, dedupeKey string) []byte {
	sourceKind := strings.ToLower(strings.TrimSpace(source.Kind))
	sourceIdentity := strings.TrimSpace(source.Name)
	if source.ID != nil {
		sourceIdentity = strconv.FormatInt(*source.ID, 10)
	}
	sum := sha256.Sum256([]byte(sourceKind + "\x00" + sourceIdentity + "\x00" + strings.TrimSpace(dedupeKey)))
	return sum[:]
}

func mustJSON(value any) []byte {
	if value == nil {
		return []byte("{}")
	}
	b, err := json.Marshal(value)
	if err != nil {
		return []byte("{}")
	}
	return b
}

func optionalAddr(value string) *netip.Addr {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil
	}
	addr, err := netip.ParseAddr(value)
	if err != nil {
		return nil
	}
	return &addr
}

func pgUUID(id uuid.UUID) pgtype.UUID {
	return pgtype.UUID{Bytes: [16]byte(id), Valid: true}
}

func uuidFromPG(id pgtype.UUID) uuid.UUID {
	if !id.Valid {
		return uuid.Nil
	}
	return uuid.UUID(id.Bytes)
}

func pgTimestamptz(t time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: t.UTC(), Valid: true}
}

func timeFromPG(t pgtype.Timestamptz) time.Time {
	if !t.Valid {
		return time.Time{}
	}
	return t.Time.UTC()
}

func pgOptionalTimestamptz(t time.Time) pgtype.Timestamptz {
	if t.IsZero() {
		return pgtype.Timestamptz{}
	}
	return pgTimestamptz(t)
}

func pgInt8Ptr(value *int64) pgtype.Int8 {
	if value == nil {
		return pgtype.Int8{}
	}
	return pgtype.Int8{Int64: *value, Valid: true}
}
