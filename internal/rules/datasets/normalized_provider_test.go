package datasets

import (
	"context"
	"encoding/json"
	"testing"

	runtimev2 "github.com/open-sspm/open-sspm-spec/gen/go/opensspm/runtime/v2"
	"github.com/open-sspm/open-sspm/internal/db/gen"
)

type normalizedQueryStub struct {
	identities             []gen.ListNormalizedIdentitiesRow
	entitlementAssignments []gen.ListNormalizedEntitlementAssignmentsRow
}

func (s normalizedQueryStub) ListNormalizedIdentities(context.Context) ([]gen.ListNormalizedIdentitiesRow, error) {
	return s.identities, nil
}

func (s normalizedQueryStub) ListNormalizedEntitlementAssignments(context.Context) ([]gen.ListNormalizedEntitlementAssignmentsRow, error) {
	return s.entitlementAssignments, nil
}

func TestNormalizedProviderDatasetsExposePostureAndAnchor(t *testing.T) {
	t.Parallel()

	provider := &NormalizedProvider{
		Q: normalizedQueryStub{
			identities: []gen.ListNormalizedIdentitiesRow{
				{
					IdentityID: 1, IdentityKind: "human", IdentityEmail: "managed@example.com", IdentityDisplayName: "Managed Person",
					IdentityManaged: true, IdentityPosture: "managed", IdentityAnchorState: "anchored",
					AuthoritativeSourceKind: "okta", AuthoritativeSourceName: "example.okta.com", AuthoritativeExternalID: "00u123",
				},
				{
					IdentityID: 2, IdentityKind: "unknown", IdentityEmail: "shadow@example.com", IdentityDisplayName: "Shadow User",
					IdentityManaged: false, IdentityPosture: "unmanaged", IdentityAnchorState: "missing_anchor",
				},
			},
			entitlementAssignments: []gen.ListNormalizedEntitlementAssignmentsRow{{
				EntitlementID: 101, IdentityID: 8, IdentityKind: "unknown", IdentityEmail: "shadow@example.com", IdentityDisplayName: "Shadow User",
				IdentityManaged: false, IdentityPosture: "unmanaged", IdentityAnchorState: "missing_anchor",
				AccountSourceKind: "github", AccountSourceName: "acme", AccountExternalID: "shadow-gh",
				EntitlementKind: "repo_role", EntitlementResource: "repo:acme/prod", EntitlementPermission: "owner",
			}},
		},
	}

	type identityRow struct {
		Managed bool   `json:"managed"`
		Posture string `json:"posture"`
		Anchor  struct {
			State      string `json:"state"`
			SourceKind string `json:"source_kind"`
		} `json:"anchor"`
	}

	res := provider.GetDataset(context.Background(), runtimev2.DatasetRef{Dataset: "normalized:identities", Version: 1})
	if res.Error != nil || len(res.Rows) != 2 {
		t.Fatalf("GetDataset(identities) = rows:%d err:%v, want 2/nil", len(res.Rows), res.Error)
	}
	var managed, unmanaged identityRow
	if err := json.Unmarshal(res.Rows[0], &managed); err != nil {
		t.Fatalf("unmarshal managed row: %v", err)
	}
	if err := json.Unmarshal(res.Rows[1], &unmanaged); err != nil {
		t.Fatalf("unmarshal unmanaged row: %v", err)
	}
	if !managed.Managed || managed.Posture != "managed" || managed.Anchor.State != "anchored" || managed.Anchor.SourceKind != "okta" {
		t.Fatalf("managed row = %+v", managed)
	}
	if unmanaged.Managed || unmanaged.Posture != "unmanaged" || unmanaged.Anchor.State != "missing_anchor" {
		t.Fatalf("unmanaged row = %+v", unmanaged)
	}

	res = provider.GetDataset(context.Background(), runtimev2.DatasetRef{Dataset: "normalized:entitlement_assignments", Version: 1})
	if res.Error != nil || len(res.Rows) != 1 {
		t.Fatalf("GetDataset(entitlement_assignments) = rows:%d err:%v, want 1/nil", len(res.Rows), res.Error)
	}
	var assignment struct {
		Identity identityRow `json:"identity"`
		Account  struct {
			ExternalID string `json:"external_id"`
		} `json:"account"`
	}
	if err := json.Unmarshal(res.Rows[0], &assignment); err != nil {
		t.Fatalf("unmarshal assignment row: %v", err)
	}
	if assignment.Identity.Posture != "unmanaged" || assignment.Identity.Anchor.State != "missing_anchor" || assignment.Account.ExternalID != "shadow-gh" {
		t.Fatalf("assignment row = %+v", assignment)
	}
}
