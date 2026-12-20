package identityoutbox

import (
	"errors"
	"testing"

	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
)

func TestCanonicalRiskEpochDoesNotWidenGenericWorkLifecycle(t *testing.T) {
	_, spec := canonicalLifecycleFixture(t)
	spec.Schema, spec.AggregateKind = identity.LifecycleRiskEpochPublishedV1, identity.LifecycleAggregateRiskVelocityEpochV1
	spec.Payload = identity.LifecycleIdentityCreatedPayloadV1{}
	spec.EpochPublished.BeforeVersion, spec.AggregateVersion = 0, 1
	envelope, err := identity.NewLifecycleEnvelopeV1(spec)
	if err != nil {
		t.Fatal(err)
	}
	projection, err := kernel.NewRiskEpochPublicationLifecycle(envelope)
	if err != nil {
		t.Fatal(err)
	}
	r, err := projection.StagedLifecycle()
	if err != nil {
		t.Fatal(err)
	}
	var invalid identity.InvalidInputError
	if _, err := lifecycleEnvelope(r); !errors.As(err, &invalid) {
		t.Fatal("dedicated native publication enabled generic Work persistence", err)
	}
}
