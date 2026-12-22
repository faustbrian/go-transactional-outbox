package identityoutbox

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/faustbrian/go-authorization/v3"
	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
	"github.com/jackc/pgx/v5"
)

// Matches the native consumer's closed contract without depending on the
// native risk module or on any of its domain operations.
type riskReplayCompletedWriter interface {
	RiskReplayCompletedSchema() identity.LifecycleEventSchemaV1
	PersistRiskReplayCompleted(context.Context, pgx.Tx, kernel.RiskReplayCompletedLifecycle) (bool, error)
}

func riskReplayCompletedProjection(t *testing.T) (identity.LifecycleEnvelopeSpecV1, identity.LifecycleEnvelopeV1, kernel.RiskReplayCompletedLifecycle) {
	t.Helper()
	occurredAt := time.Date(2026, 12, 22, 1, 2, 3, 4000, time.UTC)
	spec := identity.LifecycleEnvelopeSpecV1{
		EventID: "BQUFBQUFBQUFBQUFBQUFBQ", Schema: identity.LifecycleRiskReplayCompletedV1, SchemaMajor: 1,
		AggregateKind: identity.LifecycleAggregateRiskVelocityReplayV1, AggregateID: "AQEBAQEBAQEBAQEBAQEBAQ", AggregateVersion: 7,
		TenantID: "AgICAgICAgICAgICAgICAg", CommandID: "BAQEBAQEBAQEBAQEBAQEBA", OccurredAtMicroseconds: occurredAt.UnixMicro(), PolicyVersion: 9,
		Actor: identity.LifecycleActorV1{Kind: authorization.SubjectServiceAccount, ID: "AwMDAwMDAwMDAwMDAwMDAw"}, CorrelationID: "BAQEBAQEBAQEBAQEBAQEBA",
		ReplayCompleted: identity.LifecycleRiskReplayCompletedPayloadV1{Completed: true},
	}
	canonical, err := identity.NewLifecycleEnvelopeV1(spec)
	if err != nil {
		t.Fatal(err)
	}
	projection, err := kernel.NewRiskReplayCompletedLifecycle(canonical)
	if err != nil {
		t.Fatal(err)
	}
	return spec, canonical, projection
}

func TestCanonicalRiskReplayCompletedProjectsOriginalEnvelope(t *testing.T) {
	contributor, err := NewContributor()
	if err != nil {
		t.Fatal(err)
	}
	writer, ok := any(contributor).(riskReplayCompletedWriter)
	if !ok || writer.RiskReplayCompletedSchema() != identity.LifecycleRiskReplayCompletedV1 {
		t.Fatal("existing contributor lacks the native risk replay projection")
	}
	if contributor.RiskEpochPublicationSchema() != identity.LifecycleRiskEpochPublishedV1 || contributor.RiskEpochUnavailableSchema() != identity.LifecycleRiskEpochUnavailableV1 {
		t.Fatal("replay projection replaced an epoch selection")
	}
	spec, canonical, projection := riskReplayCompletedProjection(t)
	staged, err := projection.StagedLifecycle()
	if err != nil {
		t.Fatal(err)
	}
	wire, err := canonical.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	occurredAt := time.UnixMicro(spec.OccurredAtMicroseconds).UTC()

	ctx := context.Background()
	tx := &unavailableProjectionTx{t: t}
	inserted, err := writer.PersistRiskReplayCompleted(ctx, tx, projection)
	if !inserted || err != nil {
		t.Fatal("new projection did not report insertion", inserted, err)
	}
	if len(tx.claim) != 6 || tx.claim[0] != staged.ID || tx.claim[1] != string(spec.TenantID) || tx.claim[5] != string(spec.EventID) {
		t.Fatal("canonical retained binding lost original transport or event identity")
	}
	if len(tx.message) != 10 || tx.message[0] != staged.ID || tx.message[1] != string(spec.Schema) || tx.message[6] != string(spec.EventID) || tx.message[8] != occurredAt || tx.message[9] != occurredAt {
		t.Fatal("outbox message lost its original event or occurrence identity")
	}
	payload, ok := tx.message[2].([]byte)
	if !ok || !bytes.Equal(payload, wire) {
		t.Fatal("outbox message did not retain the canonical event bytes")
	}

	// The synthetic transaction supplies the retained owner's duplicate reply;
	// it is not proof of SQL execution, commit or durable replay.
	tx.message = nil
	inserted, err = writer.PersistRiskReplayCompleted(ctx, tx, projection)
	if inserted || err != nil || tx.message != nil {
		t.Fatal("retained exact duplicate unexpectedly submitted another message", inserted, err)
	}

	if inserted, err := writer.PersistRiskReplayCompleted(ctx, tx, kernel.RiskReplayCompletedLifecycle{}); inserted || err == nil {
		t.Fatal("zero replay projection persisted")
	}
	if inserted, err := writer.PersistRiskReplayCompleted(ctx, nil, projection); inserted || err == nil {
		t.Fatal("replay projection persisted without the native transaction")
	}
}

func TestCanonicalRiskReplayCompletedIsNotAGenericWorkArm(t *testing.T) {
	_, _, projection := riskReplayCompletedProjection(t)
	staged, err := projection.StagedLifecycle()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := canonicalLifecycleEnvelope(staged); err == nil {
		t.Fatal("generic lifecycle projection admitted replay completion")
	}
}
