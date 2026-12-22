//go:build integration

package identityoutbox_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/faustbrian/go-authorization/v3"
	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
	identityoutbox "github.com/faustbrian/go-transactional-outbox/postgres/identity"
	"github.com/jackc/pgx/v5"
)

type replayCompletedOutboxWriter interface {
	PersistRiskReplayCompleted(context.Context, pgx.Tx, kernel.RiskReplayCompletedLifecycle) (bool, error)
}

func riskReplayProjection(t *testing.T, change ...func(*identity.LifecycleEnvelopeSpecV1)) (kernel.RiskReplayCompletedLifecycle, identity.LifecycleEnvelopeSpecV1) {
	t.Helper()
	spec := identity.LifecycleEnvelopeSpecV1{EventID: "BQUFBQUFBQUFBQUFBQUFBQ", Schema: identity.LifecycleRiskReplayCompletedV1,
		SchemaMajor: 1, AggregateKind: identity.LifecycleAggregateRiskVelocityReplayV1, AggregateID: "AQEBAQEBAQEBAQEBAQEBAQ", AggregateVersion: 7,
		TenantID: "AgICAgICAgICAgICAgICAg", CommandID: "BAQEBAQEBAQEBAQEBAQEBA", OccurredAtMicroseconds: time.Date(2026, 12, 22, 1, 2, 3, 4000, time.UTC).UnixMicro(), PolicyVersion: 9,
		Actor: identity.LifecycleActorV1{Kind: authorization.SubjectServiceAccount, ID: "AwMDAwMDAwMDAwMDAwMDAw"}, CorrelationID: "BAQEBAQEBAQEBAQEBAQEBA",
		ReplayCompleted: identity.LifecycleRiskReplayCompletedPayloadV1{Completed: true}}
	for _, mutate := range change {
		mutate(&spec)
	}
	envelope, err := identity.NewLifecycleEnvelopeV1(spec)
	if err != nil {
		t.Fatal(err)
	}
	projection, err := kernel.NewRiskReplayCompletedLifecycle(envelope)
	if err != nil {
		t.Fatal(err)
	}
	return projection, spec
}

func TestCanonicalRiskReplayBorrowedTransactionPersistenceIntegration(t *testing.T) {
	ctx, pool, installIndex := canonicalOutboxDatabase(t)
	installIndex()
	contributor, err := identityoutbox.NewContributor()
	if err != nil {
		t.Fatal(err)
	}
	writer := any(contributor).(replayCompletedOutboxWriter)
	projection, spec := riskReplayProjection(t)
	staged, err := projection.StagedLifecycle()
	if err != nil {
		t.Fatal(err)
	}
	messages := func(want int) {
		t.Helper()
		var bindings, count int
		if err := pool.Raw().QueryRow(ctx, `SELECT (SELECT count(*) FROM public.identity_outbox_bindings), (SELECT count(*) FROM public.outbox_messages)`).Scan(&bindings, &count); err != nil || bindings != 1 || count != want {
			t.Fatal("replay completion binding or message count changed", bindings, count, err)
		}
	}
	persist := func(p kernel.RiskReplayCompletedLifecycle) (bool, error) {
		t.Helper()
		tx, err := pool.Raw().Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		inserted, err := writer.PersistRiskReplayCompleted(ctx, tx, p)
		if err == nil {
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
		}
		return inserted, err
	}

	if inserted, err := persist(projection); !inserted || err != nil {
		t.Fatal("replay completion did not report new persistence", inserted, err)
	}
	messages(1)
	var transport, canonical string
	var payload []byte
	if err := pool.Raw().QueryRow(ctx, `SELECT m.id,m.payload,b.canonical_event_id FROM public.outbox_messages m JOIN public.identity_outbox_bindings b ON b.effect_id=m.id`).Scan(&transport, &payload, &canonical); err != nil {
		t.Fatal(err)
	}
	parsed, err := identity.ParseLifecycleEnvelopeV1(payload)
	if err != nil || parsed.Record() != spec || transport != staged.ID || canonical != string(spec.EventID) {
		t.Fatal("replay completion replaced its canonical payload or identity", err)
	}

	// An exact duplicate is a proven duplicate and adds no message.
	if inserted, err := persist(projection); inserted || err != nil {
		t.Fatal("exact duplicate was not reported as retained", inserted, err)
	}
	messages(1)

	// The same event identity with different bytes is a conflict.
	for name, mutate := range map[string]func(*identity.LifecycleEnvelopeSpecV1){
		"changed generation": func(s *identity.LifecycleEnvelopeSpecV1) { s.AggregateVersion = 8 },
		"changed occurrence": func(s *identity.LifecycleEnvelopeSpecV1) { s.OccurredAtMicroseconds++ },
		"changed epoch":      func(s *identity.LifecycleEnvelopeSpecV1) { s.AggregateID = "BgYGBgYGBgYGBgYGBgYGBg" },
	} {
		changed, _ := riskReplayProjection(t, mutate)
		var conflict identity.ConflictError
		if inserted, err := persist(changed); inserted || !errors.As(err, &conflict) {
			t.Fatal("same event ID with different bytes was not a conflict", name, inserted, err)
		}
		messages(1)
	}
}
