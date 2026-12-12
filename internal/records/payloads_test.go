package records

import "testing"

func TestStateUpsertValidateAndEnvelope(t *testing.T) {
	t.Parallel()

	if err := (StateUpsert{Resource: ResourceIdentity, Key: "okta:user:00u1"}).Validate(); err == nil {
		t.Fatal("expected missing payload to be rejected")
	}
	if err := (StateUpsert{
		Resource: ResourceGroup,
		Key:      "okta:user:00u1",
		Payload:  IdentityPayload{ExternalID: "00u1"},
	}).Validate(); err == nil {
		t.Fatal("expected payload resource mismatch to be rejected")
	}

	payload := IdentityPayload{
		ExternalID:  " 00u1 ",
		Email:       " user@example.com ",
		DisplayName: " User Example ",
	}
	if err := (StateUpsert{Resource: ResourceIdentity, Key: "okta:user:00u1", Payload: payload}).Validate(); err != nil {
		t.Fatalf("expected valid payload: %v", err)
	}
	env := payload.ToEnvelope()
	if env.Resource != ResourceIdentity || env.SchemaVersion != 1 || env.ExternalID != "00u1" || env.Attributes["email"] != "user@example.com" {
		t.Fatalf("unexpected envelope: %+v", env)
	}
}
