package identityoutbox

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/faustbrian/go-authorization/v3"
	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
)

func canonicalSessionFamilyRevokedFixture(t *testing.T) (kernel.StagedLifecycle, identity.LifecycleEnvelopeSpecV1) {
	t.Helper()
	_, spec := canonicalLifecycleFixture(t)
	spec.Schema, spec.AggregateKind, spec.AggregateVersion = identity.LifecycleSessionFamilyRevokedV1, identity.LifecycleAggregateSessionFamilyV1, 8
	spec.Payload = identity.LifecycleIdentityCreatedPayloadV1{}
	spec.SessionFamilyRevoked = identity.LifecycleSessionFamilyRevokedPayloadV1{BeforeVersion: 7}
	envelope, err := identity.NewLifecycleEnvelopeV1(spec)
	if err != nil {
		t.Fatal(err)
	}
	r := lifecycleFixture()
	r.EventType, r.OperationID, r.EventIndex = string(spec.Schema), "identity.session.revoke-family", 0
	r.BeforeVersion, r.AfterVersion = 7, 8
	r.TenantID, r.CommandID = spec.TenantID, spec.CommandID
	r.UserID = "BQUFBQUFBQUFBQUFBQUFBQ"
	r.SubjectType, r.SubjectID = "session_family", string(spec.AggregateID)
	r.CanonicalEnvelope = envelope
	return r, spec
}

func TestCanonicalSessionFamilyRevokedPreservesOriginalEventAndTransport(t *testing.T) {
	r, spec := canonicalSessionFamilyRevokedFixture(t)
	got, err := lifecycleEnvelope(r)
	if err != nil {
		t.Fatal("guarded canonical family event rejected", err)
	}
	parsed, err := identity.ParseLifecycleEnvelopeV1(got.Payload)
	if err != nil || parsed.Record() != spec {
		t.Fatal("writer changed typed family event", err)
	}
	wire, err := r.CanonicalEnvelope.MarshalBinary()
	if err != nil || !bytes.Equal(got.Payload, wire) || got.ID != r.ID || got.IdempotencyKey != string(spec.EventID) || got.Topic != string(spec.Schema) || got.PayloadVersion != 1 || got.CreatedAt != r.OccurredAt || got.AvailableAt != r.OccurredAt {
		t.Fatal("writer changed original family event/binding/time", err)
	}
	if got.Metadata["identity.tenant_id"] != string(r.TenantID) || got.Metadata["identity.command_id"] != string(r.CommandID) {
		t.Fatal("writer changed original tenant/command metadata")
	}
	c, err := NewContributor()
	if err != nil {
		t.Fatal(err)
	}
	capability, ok := any(c).(interface {
		CanonicalSessionFamilyRevokedLifecycleSchema() identity.LifecycleEventSchemaV1
	})
	if !ok || capability.CanonicalSessionFamilyRevokedLifecycleSchema() != identity.LifecycleSessionFamilyRevokedV1 || c.CanonicalSessionRevokedLifecycleSchema() != identity.LifecycleSessionRevokedV1 || c.CanonicalLifecycleSchema() != identity.LifecycleIdentityCreatedV1 {
		t.Fatal("family capability missing or displaced existing schemas")
	}
	single, _ := canonicalSessionRevokedFixture(t)
	singleEvent, err := lifecycleEnvelope(single)
	if err != nil || singleEvent.OrderingKey == got.OrderingKey {
		t.Fatal("family ordering scope aliased a single session", err)
	}
}

func TestCanonicalSessionFamilyRevokedKeepsDefaultScalarPublication(t *testing.T) {
	r, _ := canonicalSessionFamilyRevokedFixture(t)
	r.CanonicalEnvelope = identity.LifecycleEnvelopeV1{}
	got, err := lifecycleEnvelope(r)
	if err != nil || got.IdempotencyKey != r.ID || !bytes.Contains(got.Payload, []byte(`"profile":"identity-lifecycle-v1"`)) || !bytes.Contains(got.Payload, []byte(`"event_type":"session_family.revoked.v1"`)) {
		t.Fatal("default family scalar publication changed", err)
	}
}

func TestCanonicalSessionFamilyRevokedDeniesMismatchedProjectionBeforePersistence(t *testing.T) {
	for name, edit := range map[string]func(*kernel.StagedLifecycle){
		"single-session operation": func(r *kernel.StagedLifecycle) { r.OperationID = "identity.session.revoke-one" },
		"single-session subject":   func(r *kernel.StagedLifecycle) { r.SubjectType = "session" },
		"missing effective user":   func(r *kernel.StagedLifecycle) { r.UserID = "" },
		"wrong predecessor":        func(r *kernel.StagedLifecycle) { r.BeforeVersion = 6 },
		"wrong successor":          func(r *kernel.StagedLifecycle) { r.AfterVersion = 9 },
		"wrong index":              func(r *kernel.StagedLifecycle) { r.EventIndex = 1 },
		"foreign family":           func(r *kernel.StagedLifecycle) { r.SubjectID = "BgYGBgYGBgYGBgYGBgYGBg" },
		"foreign tenant":           func(r *kernel.StagedLifecycle) { r.TenantID = "BgYGBgYGBgYGBgYGBgYGBg" },
		"foreign command":          func(r *kernel.StagedLifecycle) { r.CommandID = "BgYGBgYGBgYGBgYGBgYGBg" },
		"foreign event":            func(r *kernel.StagedLifecycle) { r.EventType = "session.revoked.v1" },
		"destructive cascade":      func(r *kernel.StagedLifecycle) { r.CascadeID = "BgYGBgYGBgYGBgYGBgYGBg"; r.CascadeGeneration = 1 },
		"non-service actor": func(r *kernel.StagedLifecycle) {
			spec := r.CanonicalEnvelope.Record()
			spec.Actor.Kind = authorization.SubjectUser
			var err error
			r.CanonicalEnvelope, err = identity.NewLifecycleEnvelopeV1(spec)
			if err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			r, _ := canonicalSessionFamilyRevokedFixture(t)
			edit(&r)
			c, err := NewContributor()
			if err != nil {
				t.Fatal(err)
			}
			queries, writes := 0, 0
			err = c.persist(t.Context(), func(context.Context, string, ...any) (int64, error) { writes++; return 1, nil }, func(context.Context, string, ...any) (bool, error) { queries++; return true, nil }, r)
			if !errors.As(err, new(identity.InvalidInputError)) || queries != 0 || writes != 0 {
				t.Fatal("mismatched family projection reached persistence", err)
			}
		})
	}
}
