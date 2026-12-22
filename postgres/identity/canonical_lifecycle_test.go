package identityoutbox

import (
	"github.com/faustbrian/go-authorization/v3"
	"strings"
	"testing"

	identity "github.com/faustbrian/go-identity"
)

func canonicalLifecycleFixture(t *testing.T) (identity.LifecycleEnvelopeV1, identity.LifecycleEnvelopeSpecV1) {
	t.Helper()
	event, err := identity.NewLifecycleEventID()
	if err != nil {
		t.Fatal(err)
	}
	spec := identity.LifecycleEnvelopeSpecV1{EventID: event, Schema: identity.LifecycleIdentityCreatedV1, SchemaMajor: 1, AggregateKind: identity.LifecycleAggregateIdentityV1,
		AggregateID: "AQEBAQEBAQEBAQEBAQEBAQ", AggregateVersion: 1, TenantID: "AgICAgICAgICAgICAgICAg", CommandID: "AwMDAwMDAwMDAwMDAwMDAw", OccurredAtMicroseconds: lifecycleFixture().OccurredAt.UnixMicro(), PolicyVersion: 1,
		CorrelationID: "AwMDAwMDAwMDAwMDAwMDAw", Payload: identity.LifecycleIdentityCreatedPayloadV1{Status: identity.StatusActive}}
	spec.Actor.Kind = authorization.SubjectServiceAccount
	spec.Actor.ID = "BAQEBAQEBAQEBAQEBAQEBA"
	envelope, err := identity.NewLifecycleEnvelopeV1(spec)
	if err != nil {
		t.Fatal(err)
	}
	return envelope, spec
}

func TestCanonicalLifecycleRetainsExistingTransportIdentity(t *testing.T) {
	canonical, spec := canonicalLifecycleFixture(t)
	r := lifecycleFixture()
	r.EventType = "identity.created.v1"
	r.OperationID = "identity.user.create"
	r.EventIndex = 0
	r.BeforeVersion = 0
	r.AfterVersion = 1
	r.TenantID = spec.TenantID
	r.CommandID = spec.CommandID
	r.UserID = identity.UserID(spec.AggregateID)
	r.SubjectID = string(spec.AggregateID)
	r.CanonicalEnvelope = canonical
	envelope, err := lifecycleEnvelope(r)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := identity.ParseLifecycleEnvelopeV1(envelope.Payload)
	if err != nil || parsed.Record() != spec || envelope.ID != r.ID || envelope.IdempotencyKey != string(spec.EventID) {
		t.Fatal("canonical payload or existing transport binding changed", err)
	}
	r.TenantID = "another-tenant"
	if _, err := lifecycleEnvelope(r); err == nil {
		t.Fatal("canonical event was transplanted across the original native scope")
	}
}

func TestCanonicalLifecycleIndexSQLIsTheWritersCheck(t *testing.T) {
	if CanonicalLifecycleIndexSQL != canonicalLifecycleIndexSQL || !strings.Contains(CanonicalLifecycleIndexSQL, "identity_outbox_canonical_event_id") {
		t.Fatal("exported readiness SQL drifted from the writer's index check")
	}
}
