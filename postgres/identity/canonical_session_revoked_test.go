package identityoutbox

import (
	"bytes"
	"context"
	"errors"
	"testing"

	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
)

func canonicalSessionRevokedFixture(t *testing.T) (kernel.StagedLifecycle, identity.LifecycleEnvelopeSpecV1) {
	t.Helper()
	_, spec := canonicalLifecycleFixture(t)
	spec.Schema, spec.AggregateKind, spec.AggregateVersion = identity.LifecycleSessionRevokedV1, identity.LifecycleAggregateSessionV1, 8
	spec.Payload = identity.LifecycleIdentityCreatedPayloadV1{}
	spec.SessionRevoked = identity.LifecycleSessionRevokedPayloadV1{BeforeVersion: 7}
	envelope, err := identity.NewLifecycleEnvelopeV1(spec)
	if err != nil {
		t.Fatal(err)
	}
	r := lifecycleFixture()
	r.EventType, r.OperationID, r.EventIndex = string(spec.Schema), "identity.session.revoke-one", 0
	r.BeforeVersion, r.AfterVersion = 7, 8
	r.TenantID, r.CommandID = spec.TenantID, spec.CommandID
	r.UserID = "BQUFBQUFBQUFBQUFBQUFBQ"
	r.SubjectType, r.SubjectID = "session", string(spec.AggregateID)
	r.CanonicalEnvelope = envelope
	return r, spec
}

func TestCanonicalSessionRevokedPreservesOriginalEventAndTransport(t *testing.T) {
	r, spec := canonicalSessionRevokedFixture(t)
	got, err := lifecycleEnvelope(r)
	if err != nil {
		t.Fatal("selected canonical session revocation was rejected", err)
	}
	parsed, err := identity.ParseLifecycleEnvelopeV1(got.Payload)
	if err != nil || parsed.Record() != spec {
		t.Fatal("writer changed the typed session revocation", err)
	}
	wire, err := r.CanonicalEnvelope.MarshalBinary()
	if err != nil || !bytes.Equal(got.Payload, wire) || got.ID != r.ID || got.IdempotencyKey != string(spec.EventID) || got.Topic != string(spec.Schema) || got.PayloadVersion != 1 || got.CreatedAt != r.OccurredAt || got.AvailableAt != r.OccurredAt {
		t.Fatal("writer replaced original session event binding or time", err)
	}
	c, err := NewContributor()
	if err != nil {
		t.Fatal(err)
	}
	capability, ok := any(c).(interface {
		CanonicalSessionRevokedLifecycleSchema() identity.LifecycleEventSchemaV1
	})
	if !ok || capability.CanonicalSessionRevokedLifecycleSchema() != identity.LifecycleSessionRevokedV1 || c.CanonicalLifecycleSchema() != identity.LifecycleIdentityCreatedV1 {
		t.Fatal("session capability is absent or replaced canonical creation")
	}
}

func TestCanonicalSessionRevokedDoesNotReplaceScalarPublication(t *testing.T) {
	r, _ := canonicalSessionRevokedFixture(t)
	r.CanonicalEnvelope = identity.LifecycleEnvelopeV1{}
	got, err := lifecycleEnvelope(r)
	if err != nil || got.IdempotencyKey != r.ID || !bytes.Contains(got.Payload, []byte(`"profile":"identity-lifecycle-v1"`)) || !bytes.Contains(got.Payload, []byte(`"event_type":"session.revoked.v1"`)) {
		t.Fatal("unselected scalar session event changed publication profile", err)
	}
}

func TestCanonicalSessionRevokedRejectsMismatchedProjectionBeforePersistence(t *testing.T) {
	for name, edit := range map[string]func(*kernel.StagedLifecycle){
		"other operation":   func(r *kernel.StagedLifecycle) { r.OperationID = "identity.session.revoke-family" },
		"wrong subject":     func(r *kernel.StagedLifecycle) { r.SubjectType = "user" },
		"missing user":      func(r *kernel.StagedLifecycle) { r.UserID = "" },
		"wrong predecessor": func(r *kernel.StagedLifecycle) { r.BeforeVersion = 6 },
		"wrong successor":   func(r *kernel.StagedLifecycle) { r.AfterVersion = 9 },
		"wrong index":       func(r *kernel.StagedLifecycle) { r.EventIndex = 1 },
		"different session": func(r *kernel.StagedLifecycle) { r.SubjectID = "BgYGBgYGBgYGBgYGBgYGBg" },
	} {
		t.Run(name, func(t *testing.T) {
			r, _ := canonicalSessionRevokedFixture(t)
			edit(&r)
			c, err := NewContributor()
			if err != nil {
				t.Fatal(err)
			}
			queries, writes := 0, 0
			err = c.persist(t.Context(), func(context.Context, string, ...any) (int64, error) { writes++; return 1, nil }, func(context.Context, string, ...any) (bool, error) { queries++; return true, nil }, r)
			if !errors.As(err, new(identity.InvalidInputError)) || queries != 0 || writes != 0 {
				t.Fatal("mismatched session projection reached persistence", err)
			}
		})
	}
}
