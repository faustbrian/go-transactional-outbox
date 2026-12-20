package identityoutbox

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
)

func canonicalHIBPConfigurationFixture(t *testing.T) (kernel.StagedLifecycle, identity.LifecycleEnvelopeSpecV1) {
	t.Helper()
	_, spec := canonicalLifecycleFixture(t)
	spec.Schema, spec.AggregateKind, spec.AggregateVersion = identity.LifecycleHIBPConfigurationChangedV1, identity.LifecycleAggregateHIBPConfigurationV1, 2
	spec.Payload = identity.LifecycleIdentityCreatedPayloadV1{}
	spec.HIBPConfigurationChanged = identity.LifecycleHIBPConfigurationChangedPayloadV1{BeforeVersion: 1}
	envelope, err := identity.NewLifecycleEnvelopeV1(spec)
	if err != nil {
		t.Fatal(err)
	}
	r := lifecycleFixture()
	r.EventType, r.OperationID, r.EventIndex = string(spec.Schema), identity.HIBPConfigurationChangeOperation().OperationID, 0
	r.BeforeVersion, r.AfterVersion, r.UserID = 1, 2, ""
	r.TenantID, r.CommandID = spec.TenantID, spec.CommandID
	r.SubjectType, r.SubjectID = "hibp_configuration", string(spec.AggregateID)
	r.CanonicalEnvelope = envelope
	return r, spec
}

func TestCanonicalHIBPConfigurationRetainsOriginalTypedEvent(t *testing.T) {
	r, spec := canonicalHIBPConfigurationFixture(t)
	envelope, err := lifecycleEnvelope(r)
	if err != nil {
		t.Fatal("typed HIBP configuration projection rejected", err)
	}
	parsed, err := identity.ParseLifecycleEnvelopeV1(envelope.Payload)
	if err != nil || parsed.Record() != spec {
		t.Fatal("HIBP configuration original scalar binding changed", err)
	}
	wire, err := r.CanonicalEnvelope.MarshalBinary()
	if err != nil || !bytes.Equal(wire, envelope.Payload) || envelope.ID != r.ID || envelope.IdempotencyKey != string(spec.EventID) || envelope.Topic != string(identity.LifecycleHIBPConfigurationChangedV1) || envelope.CreatedAt != r.OccurredAt || envelope.AvailableAt != r.OccurredAt {
		t.Fatal("HIBP configuration replaced retained identities, payload or original time", err)
	}
	c, err := NewContributor()
	if err != nil {
		t.Fatal(err)
	}
	capability, ok := any(c).(kernel.CanonicalHIBPConfigurationLifecycleContributor)
	if !ok || capability.CanonicalHIBPConfigurationLifecycleSchema() != identity.LifecycleHIBPConfigurationChangedV1 {
		t.Fatal("same writer lacks exact HIBP canonical capability")
	}
}

func TestCanonicalHIBPConfigurationRejectsSubstitutionBeforePersistence(t *testing.T) {
	for name, edit := range map[string]func(*kernel.StagedLifecycle){
		"legacy fallback":   func(r *kernel.StagedLifecycle) { r.CanonicalEnvelope = identity.LifecycleEnvelopeV1{} },
		"foreign operation": func(r *kernel.StagedLifecycle) { r.OperationID = identity.CaptchaSiteDisableOperation().OperationID },
		"foreign tenant":    func(r *kernel.StagedLifecycle) { r.TenantID = "BQUFBQUFBQUFBQUFBQUFBQ" },
		"foreign command":   func(r *kernel.StagedLifecycle) { r.CommandID = "BQUFBQUFBQUFBQUFBQUFBQ" },
		"foreign aggregate": func(r *kernel.StagedLifecycle) { r.SubjectID = "BQUFBQUFBQUFBQUFBQUFBQ" },
		"user alias":        func(r *kernel.StagedLifecycle) { r.UserID = identity.UserID(r.SubjectID) },
		"site alias":        func(r *kernel.StagedLifecycle) { r.SubjectType = "captcha_site" },
		"wrong predecessor": func(r *kernel.StagedLifecycle) { r.BeforeVersion = 0 },
		"wrong successor":   func(r *kernel.StagedLifecycle) { r.AfterVersion = 3 },
		"wrong index":       func(r *kernel.StagedLifecycle) { r.EventIndex = 1 },
		"new occurrence":    func(r *kernel.StagedLifecycle) { r.OccurredAt = r.OccurredAt.Add(time.Microsecond) },
	} {
		t.Run(name, func(t *testing.T) {
			r, _ := canonicalHIBPConfigurationFixture(t)
			edit(&r)
			c, err := NewContributor()
			if err != nil {
				t.Fatal(err)
			}
			queries, writes := 0, 0
			err = c.persist(t.Context(), func(context.Context, string, ...any) (int64, error) { writes++; return 1, nil }, func(context.Context, string, ...any) (bool, error) { queries++; return true, nil }, r)
			var invalid identity.InvalidInputError
			if !errors.As(err, &invalid) || queries != 0 || writes != 0 {
				t.Fatal("invalid HIBP configuration reached persistence", queries, writes, err)
			}
		})
	}
}
