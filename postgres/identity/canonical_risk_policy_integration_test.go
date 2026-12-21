//go:build integration

package identityoutbox

import (
	"context"
	"errors"
	"strings"
	"testing"

	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
	"github.com/jackc/pgx/v5"
)

// This exercises the existing insert and retained-binding SQL with synthetic
// metadata, not native Work authority or the policy mutation itself.
func TestCanonicalRiskPolicyNativePersistence(t *testing.T) {
	ctx, conn := sessionRevokedOutboxDatabase(t)
	c, err := NewContributor()
	if err != nil {
		t.Fatal(err)
	}
	r, spec := canonicalRiskPolicyFixture(t)
	persist := func(tx pgx.Tx, record kernel.StagedLifecycle) error {
		return c.persist(ctx, func(ctx context.Context, sql string, args ...any) (int64, error) {
			tag, err := tx.Exec(ctx, sql, args...)
			return tag.RowsAffected(), err
		}, func(ctx context.Context, sql string, args ...any) (bool, error) {
			var value bool
			err := tx.QueryRow(ctx, sql, args...).Scan(&value)
			return value, err
		}, record)
	}
	begin := func() pgx.Tx {
		t.Helper()
		tx, err := conn.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
		return tx
	}
	counts := func(messages, bindings int) {
		t.Helper()
		var gotMessages, gotBindings int
		if err := conn.QueryRow(ctx, `SELECT (SELECT count(*) FROM public.outbox_messages),(SELECT count(*) FROM public.identity_outbox_bindings)`).Scan(&gotMessages, &gotBindings); err != nil || gotMessages != messages || gotBindings != bindings {
			t.Fatal("risk policy persistence counts", gotMessages, gotBindings, err)
		}
	}
	missing := r
	missing.CanonicalEnvelope = identity.LifecycleEnvelopeV1{}
	tx := begin()
	if err := persist(tx, missing); !errors.As(err, new(identity.InvalidInputError)) {
		t.Fatal("missing typed policy envelope did not fail closed", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	counts(0, 0)
	tx = begin()
	if err := persist(tx, r); err != nil {
		t.Fatal("valid policy metadata was not inserted", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	counts(0, 0)
	tx = begin()
	for range 2 {
		if err := persist(tx, r); err != nil {
			t.Fatal("same-transaction exact policy replay", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	counts(1, 1)
	var transport, canonical, key string
	var payload []byte
	if err := conn.QueryRow(ctx, `SELECT m.id,b.canonical_event_id,m.idempotency_key,m.payload FROM public.outbox_messages m JOIN public.identity_outbox_bindings b ON b.effect_id=m.id`).Scan(&transport, &canonical, &key, &payload); err != nil || transport != r.ID || canonical != string(spec.EventID) || key != canonical {
		t.Fatal("policy persistence changed original event identities", err)
	}
	parsed, err := identity.ParseLifecycleEnvelopeV1(payload)
	if err != nil || parsed.Record() != spec {
		t.Fatal("policy insert changed exact typed envelope", err)
	}
	tx = begin()
	if err := persist(tx, r); err != nil {
		t.Fatal("committed exact policy replay", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	counts(1, 1)
	changed := r
	changed.ID = strings.Repeat("d", 64)
	tx = begin()
	if err := persist(tx, changed); !errors.As(err, new(identity.ConflictError)) {
		t.Fatal("policy replay permitted another transport binding", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	counts(1, 1)
	if _, err := conn.Exec(ctx, `DELETE FROM public.outbox_messages WHERE id=$1`, r.ID); err != nil {
		t.Fatal(err)
	}
	tx = begin()
	if err := persist(tx, r); err != nil {
		t.Fatal("retained policy replay after payload pruning", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	counts(0, 1)
	changedSpec := spec
	changedSpec.EventID, err = identity.NewLifecycleEventID()
	if err != nil {
		t.Fatal(err)
	}
	changed.CanonicalEnvelope, err = identity.NewLifecycleEnvelopeV1(changedSpec)
	if err != nil {
		t.Fatal(err)
	}
	tx = begin()
	if err := persist(tx, changed); !errors.As(err, new(identity.ConflictError)) {
		t.Fatal("pruning released command/index binding for a replacement policy event", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	counts(0, 1)
	status, err := c.recover(ctx, func(ctx context.Context, sql string, args ...any) (int16, error) {
		var value int16
		err := conn.QueryRow(ctx, sql, args...).Scan(&value)
		return value, err
	}, identity.CommandBinding{TenantID: r.TenantID, CommandID: r.CommandID}, kernel.LifecyclePlan{EventType: r.EventType, EventIndex: r.EventIndex, BeforeVersion: r.BeforeVersion, AfterVersion: r.AfterVersion})
	if err != nil || status != kernel.RecoveryCommitted {
		t.Fatal("pruning lost retained policy participant evidence", status, err)
	}
}
