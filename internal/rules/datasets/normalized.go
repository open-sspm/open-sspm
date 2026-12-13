package datasets

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	runtimev2 "github.com/open-sspm/open-sspm-spec/gen/go/opensspm/runtime/v2"
	"github.com/open-sspm/open-sspm/internal/db/gen"
	"github.com/open-sspm/open-sspm/internal/rules/engine"
)

type NormalizedProvider struct {
	Q normalizedQueryRunner

	identitiesMu     sync.Mutex
	identitiesLoaded bool
	identitiesRes    runtimev2.DatasetResult

	entitlementsMu     sync.Mutex
	entitlementsLoaded bool
	entitlementsRes    runtimev2.DatasetResult
}

const normalizedDatasetVersion = 1

type normalizedQueryRunner interface {
	ListNormalizedIdentities(context.Context) ([]gen.ListNormalizedIdentitiesRow, error)
	ListNormalizedEntitlementAssignments(context.Context) ([]gen.ListNormalizedEntitlementAssignmentsRow, error)
}

func (p *NormalizedProvider) GetDataset(ctx context.Context, ref runtimev2.DatasetRef) runtimev2.DatasetResult {
	if p == nil {
		return runtimeResultFromRowsOrError(nil, engine.DatasetError{Kind: engine.DatasetErrorMissingDataset, Err: errors.New("normalized dataset provider is nil")})
	}
	datasetKey := strings.TrimSpace(ref.Dataset)
	if datasetKey == "" {
		return runtimeResultFromRowsOrError(nil, engine.DatasetError{Kind: engine.DatasetErrorMissingDataset, Err: errors.New("dataset ref is missing dataset key")})
	}
	if err := requireNormalizedDatasetVersion(datasetKey, ref.Version); err != nil {
		return runtimeResultFromRowsOrError(nil, err)
	}
	if p.Q == nil {
		return runtimeResultFromRowsOrError(nil, engine.DatasetError{Kind: engine.DatasetErrorSyncFailed, Err: errors.New("db queries is nil")})
	}

	switch datasetKey {
	case "normalized:identities":
		p.identitiesMu.Lock()
		defer p.identitiesMu.Unlock()
		if !p.identitiesLoaded {
			rows, err := p.loadIdentities(ctx)
			res := runtimeResultFromRowsOrError(rows, err)
			if err == nil {
				p.identitiesRes = res
				p.identitiesLoaded = true
			}
			return res
		}
		return p.identitiesRes
	case "normalized:entitlement_assignments":
		p.entitlementsMu.Lock()
		defer p.entitlementsMu.Unlock()
		if !p.entitlementsLoaded {
			rows, err := p.loadEntitlementAssignments(ctx)
			res := runtimeResultFromRowsOrError(rows, err)
			if err == nil {
				p.entitlementsRes = res
				p.entitlementsLoaded = true
			}
			return res
		}
		return p.entitlementsRes
	default:
		return runtimeResultFromRowsOrError(nil, engine.DatasetError{Kind: engine.DatasetErrorMissingDataset, Err: fmt.Errorf("unsupported dataset key %q", datasetKey)})
	}
}

func requireNormalizedDatasetVersion(datasetKey string, version int) error {
	if version == 0 || version == normalizedDatasetVersion {
		return nil
	}
	return engine.DatasetError{
		Kind: engine.DatasetErrorMissingDataset,
		Err:  fmt.Errorf("%s: unsupported dataset_version %d", strings.TrimSpace(datasetKey), version),
	}
}

func (p *NormalizedProvider) loadIdentities(ctx context.Context) ([]any, error) {
	rows, err := p.Q.ListNormalizedIdentities(ctx)
	if err != nil {
		return nil, engine.DatasetError{Kind: engine.DatasetErrorSyncFailed, Err: err}
	}

	out := make([]any, 0, len(rows))
	for _, row := range rows {
		out = append(out, map[string]any{
			"id":           strconv.FormatInt(row.IdentityID, 10),
			"kind":         strings.TrimSpace(row.IdentityKind),
			"email":        strings.TrimSpace(row.IdentityEmail),
			"display_name": strings.TrimSpace(row.IdentityDisplayName),
			"managed":      row.IdentityManaged,
			"posture":      strings.TrimSpace(row.IdentityPosture),
			"anchor": map[string]any{
				"state":       strings.TrimSpace(row.IdentityAnchorState),
				"source_kind": strings.TrimSpace(row.AuthoritativeSourceKind),
				"source_name": strings.TrimSpace(row.AuthoritativeSourceName),
				"external_id": strings.TrimSpace(row.AuthoritativeExternalID),
			},
		})
	}
	return out, nil
}

func (p *NormalizedProvider) loadEntitlementAssignments(ctx context.Context) ([]any, error) {
	rows, err := p.Q.ListNormalizedEntitlementAssignments(ctx)
	if err != nil {
		return nil, engine.DatasetError{Kind: engine.DatasetErrorSyncFailed, Err: err}
	}

	out := make([]any, 0, len(rows))
	for _, row := range rows {
		tags := entitlementTags(strings.TrimSpace(row.EntitlementKind), strings.TrimSpace(row.EntitlementPermission))
		out = append(out, map[string]any{
			"resource_id": fmt.Sprintf("entitlement:%d", row.EntitlementID),
			"identity": map[string]any{
				"id":           strconv.FormatInt(row.IdentityID, 10),
				"kind":         strings.TrimSpace(row.IdentityKind),
				"email":        strings.TrimSpace(row.IdentityEmail),
				"display_name": strings.TrimSpace(row.IdentityDisplayName),
				"managed":      row.IdentityManaged,
				"posture":      strings.TrimSpace(row.IdentityPosture),
				"anchor": map[string]any{
					"state":       strings.TrimSpace(row.IdentityAnchorState),
					"source_kind": strings.TrimSpace(row.AuthoritativeSourceKind),
					"source_name": strings.TrimSpace(row.AuthoritativeSourceName),
					"external_id": strings.TrimSpace(row.AuthoritativeExternalID),
				},
			},
			"account": map[string]any{
				"source_kind": strings.TrimSpace(row.AccountSourceKind),
				"source_name": strings.TrimSpace(row.AccountSourceName),
				"external_id": strings.TrimSpace(row.AccountExternalID),
			},
			"entitlement": map[string]any{
				"kind":       strings.TrimSpace(row.EntitlementKind),
				"resource":   strings.TrimSpace(row.EntitlementResource),
				"permission": strings.TrimSpace(row.EntitlementPermission),
				"tags":       tags,
			},
		})
	}
	return out, nil
}

func entitlementTags(kind, permission string) []string {
	tags := []string{}
	if kind != "" {
		tags = append(tags, kind)
	}
	lower := strings.ToLower(permission)
	if strings.Contains(lower, "admin") || strings.Contains(lower, "owner") {
		tags = append(tags, "admin")
	}
	return tags
}
