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
	"github.com/jackc/pgx/v5/pgconn"
)

// Matches the native consumer's closed contract without depending on the
// native risk module or on any of its domain operations.
type riskEpochUnavailableWriter interface {
	RiskEpochUnavailableSchema() identity.LifecycleEventSchemaV1
	PersistRiskEpochUnavailable(context.Context, pgx.Tx, kernel.RiskEpochUnavailableLifecycle) (bool, error)
}

func TestCanonicalRiskEpochUnavailableProjectsOriginalEnvelope(t *testing.T) {
	contributor, err := NewContributor()
	if err != nil {
		t.Fatal(err)
	}
	writer, ok := any(contributor).(riskEpochUnavailableWriter)
	if !ok || writer.RiskEpochUnavailableSchema() != identity.LifecycleRiskEpochUnavailableV1 {
		t.Fatal("existing contributor lacks the native risk unavailable projection")
	}
	if contributor.RiskEpochPublicationSchema() != identity.LifecycleRiskEpochPublishedV1 {
		t.Fatal("unavailable projection replaced publication selection")
	}

	occurredAt := time.Date(2026, 12, 20, 1, 2, 3, 4000, time.UTC)
	spec := identity.LifecycleEnvelopeSpecV1{
		EventID: "BQUFBQUFBQUFBQUFBQUFBQ", Schema: identity.LifecycleRiskEpochUnavailableV1, SchemaMajor: 1,
		AggregateKind: identity.LifecycleAggregateRiskVelocityEpochV1, AggregateID: "AQEBAQEBAQEBAQEBAQEBAQ", AggregateVersion: 2,
		TenantID: "AgICAgICAgICAgICAgICAg", CommandID: "BAQEBAQEBAQEBAQEBAQEBA", OccurredAtMicroseconds: occurredAt.UnixMicro(), PolicyVersion: 9,
		Actor: identity.LifecycleActorV1{Kind: authorization.SubjectServiceAccount, ID: "AwMDAwMDAwMDAwMDAwMDAw"}, CorrelationID: "BAQEBAQEBAQEBAQEBAQEBA",
		EpochUnavailable: identity.LifecycleRiskEpochUnavailablePayloadV1{BeforeVersion: 1},
	}
	canonical, err := identity.NewLifecycleEnvelopeV1(spec)
	if err != nil {
		t.Fatal(err)
	}
	projection, err := kernel.NewRiskEpochUnavailableLifecycle(canonical)
	if err != nil {
		t.Fatal(err)
	}
	staged, err := projection.StagedLifecycle()
	if err != nil {
		t.Fatal(err)
	}
	wire, err := canonical.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	tx := &unavailableProjectionTx{t: t}
	inserted, err := writer.PersistRiskEpochUnavailable(ctx, tx, projection)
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

	// This local boundary test supplies the existing retained owner's reply; it
	// is not proof of SQL execution, transaction commit or durable replay.
	tx.message = nil
	inserted, err = writer.PersistRiskEpochUnavailable(ctx, tx, projection)
	if inserted || err != nil || tx.message != nil {
		t.Fatal("retained exact duplicate unexpectedly submitted another message", inserted, err)
	}
}

// This synthetic transaction captures the outbound immutable binding and row.
// No live database, transaction lifecycle methods or native authority are used.
type unavailableProjectionTx struct {
	pgx.Tx
	t       *testing.T
	claim   []any
	message []any
}

func (tx *unavailableProjectionTx) QueryRow(_ context.Context, query string, args ...any) pgx.Row {
	tx.t.Helper()
	switch query {
	case canonicalLifecycleIndexSQL:
		return projectionBoolRow(true)
	case canonicalLifecycleClaimSQL:
		if tx.claim != nil {
			return projectionBoolRow(false)
		}
		tx.claim = args
		return projectionBoolRow(true)
	case canonicalLifecycleBindingSQL, envelopeSQL:
		return projectionBoolRow(true)
	default:
		tx.t.Fatal("unexpected query in isolated projection")
		return nil
	}
}

func (tx *unavailableProjectionTx) Exec(_ context.Context, _ string, args ...any) (pgconn.CommandTag, error) {
	tx.message = args
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

type projectionBoolRow bool

func (row projectionBoolRow) Scan(dest ...any) error {
	*dest[0].(*bool) = bool(row)
	return nil
}
