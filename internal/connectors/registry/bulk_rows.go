package registry

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

// BatchProgressCallback builds an OnBatch callback that emits standard
// per-batch sync progress events.
func BatchProgressCallback(report func(Event), source, stage, label string) func(written, total int) {
	if report == nil {
		return nil
	}
	return func(written, total int) {
		report(Event{
			Source:  source,
			Stage:   stage,
			Current: int64(written),
			Total:   int64(total),
			Message: fmt.Sprintf("%s %d/%d", label, written, total),
		})
	}
}

type SourceAccountRow struct {
	ExternalID      string
	Email           string
	DisplayName     string
	AccountKind     string
	EntityCategory  string
	RawJSON         []byte
	LastLoginAt     pgtype.Timestamptz
	LastLoginIP     string
	LastLoginRegion string
}

type WriteSourceAccountRowsParams struct {
	SourceKind string
	SourceName string
	RunID      int64
	BatchSize  int
	Rows       []SourceAccountRow
	OnBatch    func(written, total int)
}

func WriteSourceAccountRows(ctx context.Context, q *gen.Queries, params WriteSourceAccountRowsParams) (int, error) {
	if len(params.Rows) == 0 {
		return 0, nil
	}
	if q == nil {
		return 0, fmt.Errorf("write source accounts for %s/%s: queries is nil", params.SourceKind, params.SourceName)
	}

	batchSize := params.BatchSize
	if batchSize <= 0 {
		batchSize = 1000
	}

	written := 0
	for start := 0; start < len(params.Rows); start += batchSize {
		end := min(start+batchSize, len(params.Rows))
		batch := params.Rows[start:end]

		externalIDs := make([]string, 0, len(batch))
		emails := make([]string, 0, len(batch))
		displayNames := make([]string, 0, len(batch))
		accountKinds := make([]string, 0, len(batch))
		entityCategories := make([]string, 0, len(batch))
		rawJSONs := make([][]byte, 0, len(batch))
		lastLoginAts := make([]pgtype.Timestamptz, 0, len(batch))
		lastLoginIPs := make([]string, 0, len(batch))
		lastLoginRegions := make([]string, 0, len(batch))

		for _, row := range batch {
			externalID := strings.TrimSpace(row.ExternalID)
			if externalID == "" {
				continue
			}
			externalIDs = append(externalIDs, externalID)
			emails = append(emails, row.Email)
			displayNames = append(displayNames, row.DisplayName)
			accountKinds = append(accountKinds, row.AccountKind)
			entityCategories = append(entityCategories, row.EntityCategory)
			rawJSONs = append(rawJSONs, NormalizeJSON(row.RawJSON))
			lastLoginAts = append(lastLoginAts, row.LastLoginAt)
			lastLoginIPs = append(lastLoginIPs, row.LastLoginIP)
			lastLoginRegions = append(lastLoginRegions, row.LastLoginRegion)
		}
		if len(externalIDs) == 0 {
			continue
		}

		affected, err := q.UpsertSourceAccountsBulkBySource(ctx, gen.UpsertSourceAccountsBulkBySourceParams{
			SourceKind:       params.SourceKind,
			SourceName:       params.SourceName,
			SeenInRunID:      params.RunID,
			ExternalIds:      externalIDs,
			Emails:           emails,
			DisplayNames:     displayNames,
			AccountKinds:     accountKinds,
			EntityCategories: entityCategories,
			RawJsons:         rawJSONs,
			LastLoginAts:     lastLoginAts,
			LastLoginIps:     lastLoginIPs,
			LastLoginRegions: lastLoginRegions,
		})
		if err != nil {
			return written, err
		}
		written += int(affected)
		if params.OnBatch != nil {
			params.OnBatch(end, len(params.Rows))
		}
	}
	return written, nil
}

type EntitlementRow struct {
	AccountExternalID string
	Kind              string
	Resource          string
	Permission        string
	RawJSON           []byte
}

type WriteEntitlementRowsParams struct {
	SourceKind string
	SourceName string
	RunID      int64
	BatchSize  int
	Rows       []EntitlementRow
	OnBatch    func(written, total int)
}

func WriteEntitlementRows(ctx context.Context, q *gen.Queries, params WriteEntitlementRowsParams) (int, error) {
	if len(params.Rows) == 0 {
		return 0, nil
	}
	if q == nil {
		return 0, fmt.Errorf("write entitlements for %s/%s: queries is nil", params.SourceKind, params.SourceName)
	}

	batchSize := params.BatchSize
	if batchSize <= 0 {
		batchSize = 5000
	}

	written := 0
	for start := 0; start < len(params.Rows); start += batchSize {
		end := min(start+batchSize, len(params.Rows))
		batch := params.Rows[start:end]

		accountExternalIDs := make([]string, 0, len(batch))
		kinds := make([]string, 0, len(batch))
		resources := make([]string, 0, len(batch))
		permissions := make([]string, 0, len(batch))
		rawJSONs := make([][]byte, 0, len(batch))

		for _, row := range batch {
			accountExternalID := strings.TrimSpace(row.AccountExternalID)
			if accountExternalID == "" {
				continue
			}
			accountExternalIDs = append(accountExternalIDs, accountExternalID)
			kinds = append(kinds, row.Kind)
			resources = append(resources, row.Resource)
			permissions = append(permissions, row.Permission)
			rawJSONs = append(rawJSONs, NormalizeJSON(row.RawJSON))
		}
		if len(accountExternalIDs) == 0 {
			continue
		}

		affected, err := q.UpsertEntitlementsBulkBySource(ctx, gen.UpsertEntitlementsBulkBySourceParams{
			SeenInRunID:        params.RunID,
			SourceKind:         params.SourceKind,
			SourceName:         params.SourceName,
			AccountExternalIds: accountExternalIDs,
			Kinds:              kinds,
			Resources:          resources,
			Permissions:        permissions,
			RawJsons:           rawJSONs,
		})
		if err != nil {
			return written, err
		}
		written += int(affected)
		if params.OnBatch != nil {
			params.OnBatch(end, len(params.Rows))
		}
	}
	return written, nil
}

// AppAssetRow represents a normalized app asset row for bulk upsert.
type AppAssetRow struct {
	AssetKind        string
	ExternalID       string
	ParentExternalID string
	DisplayName      string
	Status           string
	CreatedAtSource  pgtype.Timestamptz
	UpdatedAtSource  pgtype.Timestamptz
	RawJSON          []byte
}

// WriteAppAssetRowsParams configures WriteAppAssetRows.
type WriteAppAssetRowsParams struct {
	SourceKind string
	SourceName string
	RunID      int64
	BatchSize  int
	Rows       []AppAssetRow
	OnBatch    func(written, total int)
}

// WriteAppAssetRows upserts app asset rows in batches for a source sync run.
func WriteAppAssetRows(ctx context.Context, q *gen.Queries, params WriteAppAssetRowsParams) (int, error) {
	if len(params.Rows) == 0 {
		return 0, nil
	}
	if q == nil {
		return 0, fmt.Errorf("write app assets for %s/%s: queries is nil", params.SourceKind, params.SourceName)
	}

	batchSize := params.BatchSize
	if batchSize <= 0 {
		batchSize = 1000
	}

	written := 0
	for start := 0; start < len(params.Rows); start += batchSize {
		end := min(start+batchSize, len(params.Rows))
		batch := params.Rows[start:end]

		assetKinds := make([]string, 0, len(batch))
		externalIDs := make([]string, 0, len(batch))
		parentExternalIDs := make([]string, 0, len(batch))
		displayNames := make([]string, 0, len(batch))
		statuses := make([]string, 0, len(batch))
		createdAtSources := make([]pgtype.Timestamptz, 0, len(batch))
		updatedAtSources := make([]pgtype.Timestamptz, 0, len(batch))
		rawJSONs := make([][]byte, 0, len(batch))

		for _, row := range batch {
			assetKinds = append(assetKinds, row.AssetKind)
			externalIDs = append(externalIDs, row.ExternalID)
			parentExternalIDs = append(parentExternalIDs, row.ParentExternalID)
			displayNames = append(displayNames, row.DisplayName)
			statuses = append(statuses, row.Status)
			createdAtSources = append(createdAtSources, row.CreatedAtSource)
			updatedAtSources = append(updatedAtSources, row.UpdatedAtSource)
			rawJSONs = append(rawJSONs, NormalizeJSON(row.RawJSON))
		}

		affected, err := q.UpsertAppAssetsBulkBySource(ctx, gen.UpsertAppAssetsBulkBySourceParams{
			SourceKind:        params.SourceKind,
			SourceName:        params.SourceName,
			SeenInRunID:       params.RunID,
			AssetKinds:        assetKinds,
			ExternalIds:       externalIDs,
			ParentExternalIds: parentExternalIDs,
			DisplayNames:      displayNames,
			Statuses:          statuses,
			CreatedAtSources:  createdAtSources,
			UpdatedAtSources:  updatedAtSources,
			RawJsons:          rawJSONs,
		})
		if err != nil {
			return written, err
		}
		written += int(affected)
		if params.OnBatch != nil {
			params.OnBatch(end, len(params.Rows))
		}
	}
	return written, nil
}

// AppAssetOwnerRow represents a normalized app asset owner row for bulk upsert.
type AppAssetOwnerRow struct {
	AssetKind        string
	AssetExternalID  string
	OwnerKind        string
	OwnerExternalID  string
	OwnerDisplayName string
	OwnerEmail       string
	RawJSON          []byte
}

// WriteAppAssetOwnerRowsParams configures WriteAppAssetOwnerRows.
type WriteAppAssetOwnerRowsParams struct {
	SourceKind string
	SourceName string
	RunID      int64
	BatchSize  int
	Rows       []AppAssetOwnerRow
	OnBatch    func(written, total int)
}

// WriteAppAssetOwnerRows upserts app asset owner rows in batches for a source sync run.
func WriteAppAssetOwnerRows(ctx context.Context, q *gen.Queries, params WriteAppAssetOwnerRowsParams) (int, error) {
	if len(params.Rows) == 0 {
		return 0, nil
	}
	if q == nil {
		return 0, fmt.Errorf("write app asset owners for %s/%s: queries is nil", params.SourceKind, params.SourceName)
	}

	batchSize := params.BatchSize
	if batchSize <= 0 {
		batchSize = 2000
	}

	written := 0
	for start := 0; start < len(params.Rows); start += batchSize {
		end := min(start+batchSize, len(params.Rows))
		batch := params.Rows[start:end]

		assetKinds := make([]string, 0, len(batch))
		assetExternalIDs := make([]string, 0, len(batch))
		ownerKinds := make([]string, 0, len(batch))
		ownerExternalIDs := make([]string, 0, len(batch))
		ownerDisplayNames := make([]string, 0, len(batch))
		ownerEmails := make([]string, 0, len(batch))
		rawJSONs := make([][]byte, 0, len(batch))

		for _, row := range batch {
			assetKinds = append(assetKinds, row.AssetKind)
			assetExternalIDs = append(assetExternalIDs, row.AssetExternalID)
			ownerKinds = append(ownerKinds, row.OwnerKind)
			ownerExternalIDs = append(ownerExternalIDs, row.OwnerExternalID)
			ownerDisplayNames = append(ownerDisplayNames, row.OwnerDisplayName)
			ownerEmails = append(ownerEmails, row.OwnerEmail)
			rawJSONs = append(rawJSONs, NormalizeJSON(row.RawJSON))
		}

		affected, err := q.UpsertAppAssetOwnersBulkBySource(ctx, gen.UpsertAppAssetOwnersBulkBySourceParams{
			SeenInRunID:       params.RunID,
			SourceKind:        params.SourceKind,
			SourceName:        params.SourceName,
			AssetKinds:        assetKinds,
			AssetExternalIds:  assetExternalIDs,
			OwnerKinds:        ownerKinds,
			OwnerExternalIds:  ownerExternalIDs,
			OwnerDisplayNames: ownerDisplayNames,
			OwnerEmails:       ownerEmails,
			RawJsons:          rawJSONs,
		})
		if err != nil {
			return written, err
		}
		written += int(affected)
		if params.OnBatch != nil {
			params.OnBatch(end, len(params.Rows))
		}
	}
	return written, nil
}

// CredentialArtifactRow represents a normalized credential artifact row for bulk upsert.
type CredentialArtifactRow struct {
	AssetRefKind          string
	AssetRefExternalID    string
	CredentialKind        string
	ExternalID            string
	DisplayName           string
	Fingerprint           string
	ScopeJSON             []byte
	Status                string
	CreatedAtSource       pgtype.Timestamptz
	ExpiresAtSource       pgtype.Timestamptz
	LastUsedAtSource      pgtype.Timestamptz
	CreatedByKind         string
	CreatedByExternalID   string
	CreatedByDisplayName  string
	ApprovedByKind        string
	ApprovedByExternalID  string
	ApprovedByDisplayName string
	RawJSON               []byte
}

// WriteCredentialArtifactRowsParams configures WriteCredentialArtifactRows.
type WriteCredentialArtifactRowsParams struct {
	SourceKind string
	SourceName string
	RunID      int64
	BatchSize  int
	Rows       []CredentialArtifactRow
	OnBatch    func(written, total int)
}

// WriteCredentialArtifactRows upserts credential artifact rows in batches for a source sync run.
func WriteCredentialArtifactRows(ctx context.Context, q *gen.Queries, params WriteCredentialArtifactRowsParams) (int, error) {
	if len(params.Rows) == 0 {
		return 0, nil
	}
	if q == nil {
		return 0, fmt.Errorf("write credential artifacts for %s/%s: queries is nil", params.SourceKind, params.SourceName)
	}

	batchSize := params.BatchSize
	if batchSize <= 0 {
		batchSize = 2000
	}

	written := 0
	for start := 0; start < len(params.Rows); start += batchSize {
		end := min(start+batchSize, len(params.Rows))
		batch := params.Rows[start:end]

		assetRefKinds := make([]string, 0, len(batch))
		assetRefExternalIDs := make([]string, 0, len(batch))
		credentialKinds := make([]string, 0, len(batch))
		externalIDs := make([]string, 0, len(batch))
		displayNames := make([]string, 0, len(batch))
		fingerprints := make([]string, 0, len(batch))
		scopeJSONs := make([][]byte, 0, len(batch))
		statuses := make([]string, 0, len(batch))
		createdAtSources := make([]pgtype.Timestamptz, 0, len(batch))
		expiresAtSources := make([]pgtype.Timestamptz, 0, len(batch))
		lastUsedAtSources := make([]pgtype.Timestamptz, 0, len(batch))
		createdByKinds := make([]string, 0, len(batch))
		createdByExternalIDs := make([]string, 0, len(batch))
		createdByDisplayNames := make([]string, 0, len(batch))
		approvedByKinds := make([]string, 0, len(batch))
		approvedByExternalIDs := make([]string, 0, len(batch))
		approvedByDisplayNames := make([]string, 0, len(batch))
		rawJSONs := make([][]byte, 0, len(batch))

		for _, row := range batch {
			assetRefKinds = append(assetRefKinds, row.AssetRefKind)
			assetRefExternalIDs = append(assetRefExternalIDs, row.AssetRefExternalID)
			credentialKinds = append(credentialKinds, row.CredentialKind)
			externalIDs = append(externalIDs, row.ExternalID)
			displayNames = append(displayNames, row.DisplayName)
			fingerprints = append(fingerprints, row.Fingerprint)
			scopeJSONs = append(scopeJSONs, NormalizeJSON(row.ScopeJSON))
			statuses = append(statuses, row.Status)
			createdAtSources = append(createdAtSources, row.CreatedAtSource)
			expiresAtSources = append(expiresAtSources, row.ExpiresAtSource)
			lastUsedAtSources = append(lastUsedAtSources, row.LastUsedAtSource)
			createdByKinds = append(createdByKinds, row.CreatedByKind)
			createdByExternalIDs = append(createdByExternalIDs, row.CreatedByExternalID)
			createdByDisplayNames = append(createdByDisplayNames, row.CreatedByDisplayName)
			approvedByKinds = append(approvedByKinds, row.ApprovedByKind)
			approvedByExternalIDs = append(approvedByExternalIDs, row.ApprovedByExternalID)
			approvedByDisplayNames = append(approvedByDisplayNames, row.ApprovedByDisplayName)
			rawJSONs = append(rawJSONs, NormalizeJSON(row.RawJSON))
		}

		affected, err := q.UpsertCredentialArtifactsBulkBySource(ctx, gen.UpsertCredentialArtifactsBulkBySourceParams{
			SourceKind:             params.SourceKind,
			SourceName:             params.SourceName,
			SeenInRunID:            params.RunID,
			AssetRefKinds:          assetRefKinds,
			AssetRefExternalIds:    assetRefExternalIDs,
			CredentialKinds:        credentialKinds,
			ExternalIds:            externalIDs,
			DisplayNames:           displayNames,
			Fingerprints:           fingerprints,
			ScopeJsons:             scopeJSONs,
			Statuses:               statuses,
			CreatedAtSources:       createdAtSources,
			ExpiresAtSources:       expiresAtSources,
			LastUsedAtSources:      lastUsedAtSources,
			CreatedByKinds:         createdByKinds,
			CreatedByExternalIds:   createdByExternalIDs,
			CreatedByDisplayNames:  createdByDisplayNames,
			ApprovedByKinds:        approvedByKinds,
			ApprovedByExternalIds:  approvedByExternalIDs,
			ApprovedByDisplayNames: approvedByDisplayNames,
			RawJsons:               rawJSONs,
		})
		if err != nil {
			return written, err
		}
		written += int(affected)
		if params.OnBatch != nil {
			params.OnBatch(end, len(params.Rows))
		}
	}
	return written, nil
}

// CredentialAuditEventRow represents a normalized credential audit event row for bulk upsert.
type CredentialAuditEventRow struct {
	EventExternalID      string
	EventType            string
	EventTime            pgtype.Timestamptz
	ActorKind            string
	ActorExternalID      string
	ActorDisplayName     string
	TargetKind           string
	TargetExternalID     string
	TargetDisplayName    string
	CredentialKind       string
	CredentialExternalID string
	RawJSON              []byte
}

// WriteCredentialAuditEventRowsParams configures WriteCredentialAuditEventRows.
type WriteCredentialAuditEventRowsParams struct {
	SourceKind string
	SourceName string
	BatchSize  int
	Rows       []CredentialAuditEventRow
	OnBatch    func(written, total int)
}

// WriteCredentialAuditEventRows upserts credential audit event rows in batches for a source.
func WriteCredentialAuditEventRows(ctx context.Context, q *gen.Queries, params WriteCredentialAuditEventRowsParams) (int, error) {
	if len(params.Rows) == 0 {
		return 0, nil
	}
	if q == nil {
		return 0, fmt.Errorf("write credential audit events for %s/%s: queries is nil", params.SourceKind, params.SourceName)
	}

	batchSize := params.BatchSize
	if batchSize <= 0 {
		batchSize = 2000
	}

	written := 0
	for start := 0; start < len(params.Rows); start += batchSize {
		end := min(start+batchSize, len(params.Rows))
		batch := params.Rows[start:end]

		eventExternalIDs := make([]string, 0, len(batch))
		eventTypes := make([]string, 0, len(batch))
		eventTimes := make([]pgtype.Timestamptz, 0, len(batch))
		actorKinds := make([]string, 0, len(batch))
		actorExternalIDs := make([]string, 0, len(batch))
		actorDisplayNames := make([]string, 0, len(batch))
		targetKinds := make([]string, 0, len(batch))
		targetExternalIDs := make([]string, 0, len(batch))
		targetDisplayNames := make([]string, 0, len(batch))
		credentialKinds := make([]string, 0, len(batch))
		credentialExternalIDs := make([]string, 0, len(batch))
		rawJSONs := make([][]byte, 0, len(batch))

		for _, row := range batch {
			eventExternalIDs = append(eventExternalIDs, row.EventExternalID)
			eventTypes = append(eventTypes, row.EventType)
			eventTimes = append(eventTimes, row.EventTime)
			actorKinds = append(actorKinds, row.ActorKind)
			actorExternalIDs = append(actorExternalIDs, row.ActorExternalID)
			actorDisplayNames = append(actorDisplayNames, row.ActorDisplayName)
			targetKinds = append(targetKinds, row.TargetKind)
			targetExternalIDs = append(targetExternalIDs, row.TargetExternalID)
			targetDisplayNames = append(targetDisplayNames, row.TargetDisplayName)
			credentialKinds = append(credentialKinds, row.CredentialKind)
			credentialExternalIDs = append(credentialExternalIDs, row.CredentialExternalID)
			rawJSONs = append(rawJSONs, NormalizeJSON(row.RawJSON))
		}

		affected, err := q.UpsertCredentialAuditEventsBulkBySource(ctx, gen.UpsertCredentialAuditEventsBulkBySourceParams{
			SourceKind:            params.SourceKind,
			SourceName:            params.SourceName,
			EventExternalIds:      eventExternalIDs,
			EventTypes:            eventTypes,
			EventTimes:            eventTimes,
			ActorKinds:            actorKinds,
			ActorExternalIds:      actorExternalIDs,
			ActorDisplayNames:     actorDisplayNames,
			TargetKinds:           targetKinds,
			TargetExternalIds:     targetExternalIDs,
			TargetDisplayNames:    targetDisplayNames,
			CredentialKinds:       credentialKinds,
			CredentialExternalIds: credentialExternalIDs,
			RawJsons:              rawJSONs,
		})
		if err != nil {
			return written, err
		}
		written += int(affected)
		if params.OnBatch != nil {
			params.OnBatch(end, len(params.Rows))
		}
	}
	return written, nil
}
