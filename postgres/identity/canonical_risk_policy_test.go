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

func canonicalRiskPolicyFixture(t *testing.T) (kernel.StagedLifecycle, identity.LifecycleEnvelopeSpecV1) {
	t.Helper()
	_, spec := canonicalLifecycleFixture(t)
	spec.Schema, spec.AggregateKind, spec.AggregateVersion = identity.LifecycleRiskPolicyChangedV1, identity.LifecycleAggregateRiskPolicyV1, 8
	spec.Payload = identity.LifecycleIdentityCreatedPayloadV1{}
	spec.RiskPolicyChanged = identity.LifecycleRiskPolicyChangedPayloadV1{BeforeVersion: 7}
	envelope, err := identity.NewLifecycleEnvelopeV1(spec)
	if err != nil {
		t.Fatal(err)
	}
	r := lifecycleFixture()
	r.EventType, r.OperationID, r.EventIndex = string(spec.Schema), identity.RiskPolicyChangeOperation().OperationID, 0
	r.BeforeVersion, r.AfterVersion, r.UserID = 7, 8, ""
	r.TenantID, r.CommandID = spec.TenantID, spec.CommandID
	r.SubjectType, r.SubjectID = "risk_policy", string(spec.AggregateID)
	r.CanonicalEnvelope = envelope
	return r, spec
}

func TestCanonicalRiskPolicyPreservesOriginalEventAndTransport(t *testing.T) {
	r, spec := canonicalRiskPolicyFixture(t)
	got, err := lifecycleEnvelope(r)
	if err != nil {
		t.Fatal("selected canonical risk policy event rejected", err)
	}
	parsed, err := identity.ParseLifecycleEnvelopeV1(got.Payload)
	if err != nil || parsed.Record() != spec {
		t.Fatal("writer changed typed risk policy event", err)
	}
	wire, err := r.CanonicalEnvelope.MarshalBinary()
	if err != nil || !bytes.Equal(got.Payload, wire) || got.ID != r.ID || got.IdempotencyKey != string(spec.EventID) || got.Topic != string(spec.Schema) || got.PayloadVersion != 1 || got.CreatedAt != r.OccurredAt || got.AvailableAt != r.OccurredAt {
		t.Fatal("writer changed original risk policy event, transport identity or time", err)
	}
	if got.Metadata["identity.tenant_id"] != string(r.TenantID) || got.Metadata["identity.command_id"] != string(r.CommandID) {
		t.Fatal("writer changed original tenant or command metadata")
	}
	c, err := NewContributor()
	if err != nil {
		t.Fatal(err)
	}
	capability, ok := any(c).(kernel.CanonicalRiskPolicyLifecycleContributor)
	if !ok || capability.CanonicalRiskPolicyLifecycleSchema() != identity.LifecycleRiskPolicyChangedV1 {
		t.Fatal("same writer lacks exact risk policy canonical capability")
	}
}

func TestCanonicalRiskPolicyRejectsSubstitutionBeforePersistence(t *testing.T) {
	for name, edit := range map[string]func(*kernel.StagedLifecycle){
		"legacy fallback": func(r *kernel.StagedLifecycle) { r.CanonicalEnvelope = identity.LifecycleEnvelopeV1{} },
		"foreign operation": func(r *kernel.StagedLifecycle) {
			r.OperationID = identity.HIBPConfigurationChangeOperation().OperationID
		},
		"foreign tenant":     func(r *kernel.StagedLifecycle) { r.TenantID = "BQUFBQUFBQUFBQUFBQUFBQ" },
		"foreign command":    func(r *kernel.StagedLifecycle) { r.CommandID = "BQUFBQUFBQUFBQUFBQUFBQ" },
		"foreign aggregate":  func(r *kernel.StagedLifecycle) { r.SubjectID = "BQUFBQUFBQUFBQUFBQUFBQ" },
		"foreign event":      func(r *kernel.StagedLifecycle) { r.EventType = string(identity.LifecycleHIBPConfigurationChangedV1) },
		"user alias":         func(r *kernel.StagedLifecycle) { r.UserID = identity.UserID(r.SubjectID) },
		"provider alias":     func(r *kernel.StagedLifecycle) { r.SubjectType = "hibp_configuration" },
		"wrong predecessor":  func(r *kernel.StagedLifecycle) { r.BeforeVersion = 6 },
		"wrong successor":    func(r *kernel.StagedLifecycle) { r.AfterVersion = 9 },
		"wrong index":        func(r *kernel.StagedLifecycle) { r.EventIndex = 1 },
		"new occurrence":     func(r *kernel.StagedLifecycle) { r.OccurredAt = r.OccurredAt.Add(time.Microsecond) },
		"cascade ID":         func(r *kernel.StagedLifecycle) { r.CascadeID = "BQUFBQUFBQUFBQUFBQUFBQ" },
		"cascade generation": func(r *kernel.StagedLifecycle) { r.CascadeGeneration = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			r, _ := canonicalRiskPolicyFixture(t)
			edit(&r)
			c, err := NewContributor()
			if err != nil {
				t.Fatal(err)
			}
			queries, writes := 0, 0
			err = c.persist(t.Context(), func(context.Context, string, ...any) (int64, error) { writes++; return 1, nil }, func(context.Context, string, ...any) (bool, error) { queries++; return true, nil }, r)
			if !errors.As(err, new(identity.InvalidInputError)) || queries != 0 || writes != 0 {
				t.Fatal("invalid risk policy projection reached persistence", queries, writes, err)
			}
		})
	}
}
