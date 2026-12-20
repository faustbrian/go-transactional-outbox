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

func riskEpochProjection(t *testing.T, change ...func(*identity.LifecycleEnvelopeSpecV1)) (kernel.RiskEpochPublicationLifecycle, identity.LifecycleEnvelopeSpecV1) {
	t.Helper()
	spec := identity.LifecycleEnvelopeSpecV1{EventID: "BQUFBQUFBQUFBQUFBQUFBQ", Schema: identity.LifecycleRiskEpochPublishedV1,
		SchemaMajor: 1, AggregateKind: identity.LifecycleAggregateRiskVelocityEpochV1, AggregateID: "AQEBAQEBAQEBAQEBAQEBAQ", AggregateVersion: 8,
		TenantID: "AgICAgICAgICAgICAgICAg", CommandID: "BAQEBAQEBAQEBAQEBAQEBA", OccurredAtMicroseconds: time.Date(2026, 12, 20, 1, 2, 3, 4000, time.UTC).UnixMicro(), PolicyVersion: 9,
		Actor: identity.LifecycleActorV1{Kind: authorization.SubjectServiceAccount, ID: "AwMDAwMDAwMDAwMDAwMDAw"}, CorrelationID: "BAQEBAQEBAQEBAQEBAQEBA",
		EpochPublished: identity.LifecycleRiskEpochPublishedPayloadV1{BeforeVersion: 7}}
	for _, mutate := range change {
		mutate(&spec)
	}
	envelope, err := identity.NewLifecycleEnvelopeV1(spec)
	if err != nil {
		t.Fatal(err)
	}
	projection, err := kernel.NewRiskEpochPublicationLifecycle(envelope)
	if err != nil {
		t.Fatal(err)
	}
	return projection, spec
}

func TestCanonicalRiskEpochBorrowedTransactionPersistenceIntegration(t *testing.T) {
	ctx, pool, installIndex := canonicalOutboxDatabase(t)
	t.Logf("owned risk fixture loopback port=%d", pool.Raw().Config().ConnConfig.Port)
	contributor, err := identityoutbox.NewContributor()
	if err != nil {
		t.Fatal(err)
	}
	writer := any(contributor).(riskEpochPublicationWriter)
	projection, spec := riskEpochProjection(t)
	staged, err := projection.StagedLifecycle()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Raw().Exec(ctx, `CREATE TABLE public.test_risk_prefix(id text PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	begin := func(prefix string) pgx.Tx {
		t.Helper()
		tx, err := pool.Raw().Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
		if prefix != "" {
			if _, err := tx.Exec(ctx, `INSERT INTO public.test_risk_prefix VALUES($1)`, prefix); err != nil {
				t.Fatal(err)
			}
		}
		return tx
	}
	counts := func(prefixes, bindings, messages int) {
		t.Helper()
		var p, b, m int
		err := pool.Raw().QueryRow(ctx, `SELECT (SELECT count(*) FROM public.test_risk_prefix), (SELECT count(*) FROM public.identity_outbox_bindings), (SELECT count(*) FROM public.outbox_messages)`).Scan(&p, &b, &m)
		if err != nil || p != prefixes || b != bindings || m != messages {
			t.Fatal("borrowed transaction changed prefix/binding/message custody", p, b, m, err)
		}
	}
	tx := begin("missing-index")
	if inserted, err := writer.PersistRiskEpochPublication(ctx, tx, projection); inserted || err == nil {
		t.Fatal("risk publication accepted absent canonical uniqueness", inserted, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	counts(0, 0, 0)
	installIndex()
	tx = begin("")
	var invalid identity.InvalidInputError
	if inserted, err := writer.PersistRiskEpochPublication(ctx, tx, kernel.RiskEpochPublicationLifecycle{}); inserted || !errors.As(err, &invalid) {
		t.Fatal("zero metadata entered a real borrowed transaction", inserted, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	counts(0, 0, 0)
	tx = begin("rolled-back")
	if inserted, err := writer.PersistRiskEpochPublication(ctx, tx, projection); !inserted || err != nil {
		t.Fatal("valid typed risk projection did not report actual new persistence", inserted, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	counts(0, 0, 0)
	tx = begin("committed")
	if inserted, err := writer.PersistRiskEpochPublication(ctx, tx, projection); !inserted || err != nil {
		t.Fatal("rollback reserved an uncommitted canonical event", inserted, err)
	}
	if inserted, err := writer.PersistRiskEpochPublication(ctx, tx, projection); inserted || err != nil {
		t.Fatal("same-transaction exact replay was not a proven duplicate", inserted, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	counts(1, 1, 1)
	var transport, canonical, idempotency string
	var payload []byte
	if err := pool.Raw().QueryRow(ctx, `SELECT m.id,m.payload,m.idempotency_key,b.canonical_event_id FROM public.outbox_messages m JOIN public.identity_outbox_bindings b ON b.effect_id=m.id`).Scan(&transport, &payload, &idempotency, &canonical); err != nil {
		t.Fatal(err)
	}
	parsed, err := identity.ParseLifecycleEnvelopeV1(payload)
	if err != nil || parsed.Record() != spec || transport != staged.ID || len(transport) != 64 || canonical != string(spec.EventID) || idempotency != canonical {
		t.Fatal("risk publication replaced typed payload or original transport/canonical identity", err)
	}
	if _, err := pool.Raw().Exec(ctx, `DELETE FROM public.outbox_messages WHERE id=$1`, transport); err != nil {
		t.Fatal(err)
	}
	tx = begin("")
	if inserted, err := writer.PersistRiskEpochPublication(ctx, tx, projection); inserted || err != nil {
		t.Fatal("pruned original was reinserted or guessed missing", inserted, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	counts(1, 1, 0)
	for name, mutate := range map[string]func(*identity.LifecycleEnvelopeSpecV1){
		"foreign tenant": func(s *identity.LifecycleEnvelopeSpecV1) { s.TenantID = "BgYGBgYGBgYGBgYGBgYGBg" },
		"foreign command": func(s *identity.LifecycleEnvelopeSpecV1) {
			s.CommandID, s.CorrelationID = "BgYGBgYGBgYGBgYGBgYGBg", "BgYGBgYGBgYGBgYGBgYGBg"
		},
		"changed event":      func(s *identity.LifecycleEnvelopeSpecV1) { s.EventID = "BgYGBgYGBgYGBgYGBgYGBg" },
		"changed occurrence": func(s *identity.LifecycleEnvelopeSpecV1) { s.OccurredAtMicroseconds++ },
		"changed revision": func(s *identity.LifecycleEnvelopeSpecV1) {
			s.EpochPublished.BeforeVersion, s.AggregateVersion = 8, 9
		},
	} {
		foreign, _ := riskEpochProjection(t, mutate)
		tx = begin(name)
		var conflict identity.ConflictError
		if inserted, err := writer.PersistRiskEpochPublication(ctx, tx, foreign); inserted || !errors.As(err, &conflict) {
			t.Fatal("changed or foreign retained binding was guessed duplicate", name, inserted, err)
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		counts(1, 1, 0)
	}
	fresh, _ := riskEpochProjection(t, func(s *identity.LifecycleEnvelopeSpecV1) {
		s.CommandID, s.CorrelationID = "BwcHBwcHBwcHBwcHBwcHBw", "BwcHBwcHBwcHBwcHBwcHBw"
		s.EventID = "CAgICAgICAgICAgICAgICA"
		s.EpochPublished.BeforeVersion, s.AggregateVersion = 0, 1
	})
	if _, err := pool.Raw().Exec(ctx, `ALTER TABLE public.outbox_messages ADD CONSTRAINT fixture_risk_insert_failure CHECK(false) NOT VALID`); err != nil {
		t.Fatal(err)
	}
	tx = begin("failed-write")
	if inserted, err := writer.PersistRiskEpochPublication(ctx, tx, fresh); inserted || err == nil {
		t.Fatal("actual outbox failure reported new persistence or duplicate", inserted, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	counts(1, 1, 0)
	if _, err := pool.Raw().Exec(ctx, `ALTER TABLE public.outbox_messages DROP CONSTRAINT fixture_risk_insert_failure`); err != nil {
		t.Fatal(err)
	}
	tx = begin("fresh-retry")
	if inserted, err := writer.PersistRiskEpochPublication(ctx, tx, fresh); !inserted || err != nil {
		t.Fatal("failed transaction reserved first publication revision", inserted, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	counts(2, 2, 1)
	tx = begin("")
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	var stopped identity.CancelledError
	if inserted, err := writer.PersistRiskEpochPublication(cancelled, tx, fresh); inserted || !errors.As(err, &stopped) {
		t.Fatal("cancelled call entered borrowed transaction", inserted, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	counts(2, 2, 1)
}
