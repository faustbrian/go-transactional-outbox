package identityoutbox_test

import (
	"context"
	"errors"
	"testing"

	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
	identityoutbox "github.com/faustbrian/go-transactional-outbox/postgres/identity"
	"github.com/jackc/pgx/v5"
)

// Matches the consumer-owned frozen risk/postgres interface without adding an
// outbox dependency on the risk module or creating a second contract owner.
type riskEpochPublicationWriter interface {
	RiskEpochPublicationSchema() identity.LifecycleEventSchemaV1
	PersistRiskEpochPublication(context.Context, pgx.Tx, kernel.RiskEpochPublicationLifecycle) (bool, error)
}

func TestCanonicalRiskEpochConsumerIsClosedAndAdditive(t *testing.T) {
	c, err := identityoutbox.NewContributor()
	if err != nil {
		t.Fatal(err)
	}
	writer, ok := any(c).(riskEpochPublicationWriter)
	if !ok || writer.RiskEpochPublicationSchema() != identity.LifecycleRiskEpochPublishedV1 {
		t.Fatal("existing contributor lacks the exact native risk publication capability")
	}
	if c.CanonicalLifecycleSchema() != identity.LifecycleIdentityCreatedV1 || c.CanonicalCaptchaSiteLifecycleSchema() != identity.LifecycleCaptchaSiteDisabledV1 {
		t.Fatal("risk capability replaced creation or site selection")
	}
	var invalid identity.InvalidInputError
	if inserted, err := writer.PersistRiskEpochPublication(context.Background(), nil, kernel.RiskEpochPublicationLifecycle{}); inserted || !errors.As(err, &invalid) {
		t.Fatal("zero metadata/transaction must not report persistence", inserted, err)
	}
	if inserted, err := writer.PersistRiskEpochPublication(nil, nil, kernel.RiskEpochPublicationLifecycle{}); inserted || !errors.As(err, &invalid) {
		t.Fatal("nil context must not report persistence", inserted, err)
	}
	for _, contributor := range []*identityoutbox.Contributor{nil, {}} {
		closed := any(contributor).(riskEpochPublicationWriter)
		if inserted, err := closed.PersistRiskEpochPublication(context.Background(), nil, kernel.RiskEpochPublicationLifecycle{}); inserted || !errors.As(err, &invalid) {
			t.Fatal("nil/zero contributor must fail closed", inserted, err)
		}
	}
}
