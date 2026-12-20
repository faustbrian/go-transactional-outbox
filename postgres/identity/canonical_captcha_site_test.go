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

func canonicalCaptchaSiteFixture(t *testing.T) (kernel.StagedLifecycle, identity.LifecycleEnvelopeSpecV1) {
	t.Helper()
	_, spec := canonicalLifecycleFixture(t)
	spec.Schema = identity.LifecycleCaptchaSiteDisabledV1
	spec.AggregateKind = identity.LifecycleAggregateCaptchaSiteV1
	spec.AggregateVersion = 2
	spec.Payload = identity.LifecycleIdentityCreatedPayloadV1{}
	spec.SiteDisabled = identity.LifecycleCaptchaSiteDisabledPayloadV1{BeforeVersion: 1}
	envelope, err := identity.NewLifecycleEnvelopeV1(spec)
	if err != nil {
		t.Fatal(err)
	}
	r := lifecycleFixture()
	r.EventType, r.OperationID, r.EventIndex = string(spec.Schema), identity.CaptchaSiteDisableOperation().OperationID, 0
	r.BeforeVersion, r.AfterVersion = 1, 2
	r.TenantID, r.CommandID, r.UserID = spec.TenantID, spec.CommandID, ""
	r.SubjectType, r.SubjectID = "captcha_site", string(spec.AggregateID)
	r.CanonicalEnvelope = envelope
	return r, spec
}

func TestCanonicalCaptchaSiteRetainsTypedPayloadAndOriginalIdentities(t *testing.T) {
	r, spec := canonicalCaptchaSiteFixture(t)
	envelope, err := lifecycleEnvelope(r)
	if err != nil {
		t.Fatal("selected typed site-disabled lifecycle was rejected", err)
	}
	parsed, err := identity.ParseLifecycleEnvelopeV1(envelope.Payload)
	if err != nil || parsed.Record() != spec || parsed.Record().Payload != (identity.LifecycleIdentityCreatedPayloadV1{}) || parsed.Record().SiteDisabled.BeforeVersion != 1 {
		t.Fatal("canonical site union arm or original scalar custody changed", err)
	}
	wire, err := r.CanonicalEnvelope.MarshalBinary()
	if err != nil || !bytes.Equal(wire, envelope.Payload) || envelope.ID != r.ID || envelope.IdempotencyKey != string(spec.EventID) || envelope.PayloadVersion != 1 || envelope.Topic != string(identity.LifecycleCaptchaSiteDisabledV1) || envelope.CreatedAt != r.OccurredAt || envelope.AvailableAt != r.OccurredAt {
		t.Fatal("site publication replaced canonical/transport identity or payload", err)
	}
	if c, err := NewContributor(); err != nil || c.CanonicalLifecycleSchema() != identity.LifecycleIdentityCreatedV1 {
		t.Fatal("site support replaced the existing canonical creation selection", err)
	}
}

func TestCanonicalCaptchaSiteCapabilityIsAdditive(t *testing.T) {
	c, err := NewContributor()
	if err != nil {
		t.Fatal(err)
	}
	capability, ok := any(c).(kernel.CanonicalCaptchaSiteLifecycleContributor)
	if !ok || capability.CanonicalCaptchaSiteLifecycleSchema() != identity.LifecycleCaptchaSiteDisabledV1 {
		t.Fatal("same lifecycle contributor does not expose the selected native capability")
	}
}

func TestCanonicalCaptchaSiteRejectsSubstitutedProjectionBeforePersistence(t *testing.T) {
	for name, mutate := range map[string]func(*kernel.StagedLifecycle){
		"legacy-only payload": func(r *kernel.StagedLifecycle) { r.CanonicalEnvelope = identity.LifecycleEnvelopeV1{} },
		"wrong operation":     func(r *kernel.StagedLifecycle) { r.OperationID = "identity.user.create" },
		"wrong event":         func(r *kernel.StagedLifecycle) { r.EventType = "identity.created.v1" },
		"wrong index":         func(r *kernel.StagedLifecycle) { r.EventIndex = 1 },
		"wrong predecessor":   func(r *kernel.StagedLifecycle) { r.BeforeVersion = 0 },
		"wrong successor":     func(r *kernel.StagedLifecycle) { r.AfterVersion = 3 },
		"user subject":        func(r *kernel.StagedLifecycle) { r.SubjectType = "user" },
		"user alias":          func(r *kernel.StagedLifecycle) { r.UserID = identity.UserID(r.SubjectID) },
		"foreign aggregate":   func(r *kernel.StagedLifecycle) { r.SubjectID = "BQUFBQUFBQUFBQUFBQUFBQ" },
		"foreign tenant":      func(r *kernel.StagedLifecycle) { r.TenantID = "BQUFBQUFBQUFBQUFBQUFBQ" },
		"foreign command":     func(r *kernel.StagedLifecycle) { r.CommandID = "BQUFBQUFBQUFBQUFBQUFBQ" },
		"new occurrence":      func(r *kernel.StagedLifecycle) { r.OccurredAt = r.OccurredAt.Add(time.Microsecond) },
		"cascade ID":          func(r *kernel.StagedLifecycle) { r.CascadeID = "BQUFBQUFBQUFBQUFBQUFBQ" },
		"cascade generation":  func(r *kernel.StagedLifecycle) { r.CascadeGeneration = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			r, _ := canonicalCaptchaSiteFixture(t)
			mutate(&r)
			c, err := NewContributor()
			if err != nil {
				t.Fatal(err)
			}
			queries, writes := 0, 0
			err = c.persist(context.Background(), func(context.Context, string, ...any) (int64, error) {
				writes++
				return 1, nil
			}, func(context.Context, string, ...any) (bool, error) {
				queries++
				return true, nil
			}, r)
			var invalid identity.InvalidInputError
			if !errors.As(err, &invalid) || queries != 0 || writes != 0 {
				t.Fatal("invalid site projection reached durable persistence", queries, writes, err)
			}
		})
	}
}
