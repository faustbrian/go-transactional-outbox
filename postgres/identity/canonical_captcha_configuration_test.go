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

func canonicalCaptchaConfigurationFixture(t *testing.T) (kernel.StagedLifecycle, identity.LifecycleEnvelopeSpecV1) {
	t.Helper()
	r, spec := canonicalCaptchaSiteFixture(t)
	spec.Schema = identity.LifecycleCaptchaConfigurationChangedV1
	spec.SiteDisabled = identity.LifecycleCaptchaSiteDisabledPayloadV1{}
	spec.ConfigurationChanged.BeforeVersion, spec.AggregateVersion = 3, 4
	envelope, err := identity.NewLifecycleEnvelopeV1(spec)
	if err != nil {
		t.Fatal(err)
	}
	r.EventType, r.OperationID = string(spec.Schema), identity.CaptchaSiteConfigurationChangeOperation().OperationID
	r.BeforeVersion, r.AfterVersion, r.CanonicalEnvelope = 3, 4, envelope
	return r, spec
}

func TestCanonicalCaptchaConfigurationRetainsTypedPayloadAndOriginalIdentities(t *testing.T) {
	r, spec := canonicalCaptchaConfigurationFixture(t)
	envelope, err := lifecycleEnvelope(r)
	if err != nil {
		t.Fatal("selected typed configuration-change lifecycle was rejected", err)
	}
	parsed, err := identity.ParseLifecycleEnvelopeV1(envelope.Payload)
	if err != nil || parsed.Record() != spec || parsed.Record().ConfigurationChanged.BeforeVersion != 3 || parsed.Record().Payload != (identity.LifecycleIdentityCreatedPayloadV1{}) || parsed.Record().SiteDisabled != (identity.LifecycleCaptchaSiteDisabledPayloadV1{}) || parsed.Record().EpochPublished != (identity.LifecycleRiskEpochPublishedPayloadV1{}) {
		t.Fatal("configuration payload or inactive union arms changed", err)
	}
	wire, err := r.CanonicalEnvelope.MarshalBinary()
	if err != nil || !bytes.Equal(wire, envelope.Payload) || envelope.ID != r.ID || envelope.IdempotencyKey != string(spec.EventID) || envelope.Topic != r.EventType || envelope.PayloadVersion != 1 || envelope.CreatedAt != r.OccurredAt || envelope.AvailableAt != r.OccurredAt {
		t.Fatal("configuration publication replaced original payload, identity or time", err)
	}
}

func TestCanonicalCaptchaConfigurationCapabilityIsAdditive(t *testing.T) {
	c, err := NewContributor()
	if err != nil {
		t.Fatal(err)
	}
	capability, ok := any(c).(kernel.CanonicalCaptchaConfigurationLifecycleContributor)
	if !ok || capability.CanonicalCaptchaConfigurationLifecycleSchema() != identity.LifecycleCaptchaConfigurationChangedV1 {
		t.Fatal("same lifecycle contributor lacks the exact configuration capability")
	}
	if c.CanonicalLifecycleSchema() != identity.LifecycleIdentityCreatedV1 || c.CanonicalCaptchaSiteLifecycleSchema() != identity.LifecycleCaptchaSiteDisabledV1 || c.RiskEpochPublicationSchema() != identity.LifecycleRiskEpochPublishedV1 {
		t.Fatal("configuration capability replaced another selected lifecycle arm")
	}
}

func TestCanonicalCaptchaConfigurationRejectsSubstitutedProjectionBeforePersistence(t *testing.T) {
	for name, mutate := range map[string]func(*kernel.StagedLifecycle){
		"legacy-only payload": func(r *kernel.StagedLifecycle) { r.CanonicalEnvelope = identity.LifecycleEnvelopeV1{} },
		"site-disable operation": func(r *kernel.StagedLifecycle) {
			r.OperationID = identity.CaptchaSiteDisableOperation().OperationID
		},
		"wrong event":       func(r *kernel.StagedLifecycle) { r.EventType = string(identity.LifecycleCaptchaSiteDisabledV1) },
		"wrong index":       func(r *kernel.StagedLifecycle) { r.EventIndex = 1 },
		"wrong predecessor": func(r *kernel.StagedLifecycle) { r.BeforeVersion = 2 },
		"wrong successor":   func(r *kernel.StagedLifecycle) { r.AfterVersion = 5 },
		"user subject":      func(r *kernel.StagedLifecycle) { r.SubjectType = "user" },
		"user alias":        func(r *kernel.StagedLifecycle) { r.UserID = identity.UserID(r.SubjectID) },
		"foreign aggregate": func(r *kernel.StagedLifecycle) { r.SubjectID = "BQUFBQUFBQUFBQUFBQUFBQ" },
		"foreign tenant":    func(r *kernel.StagedLifecycle) { r.TenantID = "BQUFBQUFBQUFBQUFBQUFBQ" },
		"foreign command":   func(r *kernel.StagedLifecycle) { r.CommandID = "BQUFBQUFBQUFBQUFBQUFBQ" },
		"new occurrence":    func(r *kernel.StagedLifecycle) { r.OccurredAt = r.OccurredAt.Add(time.Microsecond) },
		"cascade ID":        func(r *kernel.StagedLifecycle) { r.CascadeID = "BQUFBQUFBQUFBQUFBQUFBQ" },
		"cascade generation": func(r *kernel.StagedLifecycle) {
			r.CascadeGeneration = 1
		},
	} {
		t.Run(name, func(t *testing.T) {
			r, _ := canonicalCaptchaConfigurationFixture(t)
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
				t.Fatal("invalid configuration projection reached persistence", queries, writes, err)
			}
		})
	}
}
