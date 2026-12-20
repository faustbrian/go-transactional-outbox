//go:build integration

package identityoutbox

import (
	"context"
	"errors"
	"io/fs"
	"strings"
	"testing"
	"time"

	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
	migrations "github.com/faustbrian/go-migrations/v3"
	migrationpg "github.com/faustbrian/go-migrations/v3/postgres"
	outboxpg "github.com/faustbrian/go-transactional-outbox/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

type captchaMigrationPrefix []migrations.Migration

func (s captchaMigrationPrefix) Load(ctx context.Context) ([]migrations.Migration, error) {
	return append([]migrations.Migration(nil), s...), ctx.Err()
}

// Exercise the exact owned persistence SQL on PostgreSQL transactions, without
// fabricating public Work. The native site owner separately proves same-Work
// authorization and its real domain/audit transition through PersistLifecycle.
func TestCanonicalCaptchaSitePersistenceIntegration(t *testing.T) {
	config := IdentityTestPostgresConfig(t)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	admin, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal("owned PostgreSQL unavailable")
	}
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	unique, err := identity.NewSubjectID()
	if err != nil {
		t.Fatal(err)
	}
	name := "captcha_outbox_" + string(unique)
	quoted := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+quoted); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		bounded, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := admin.Exec(bounded, "DROP DATABASE "+quoted); err != nil {
			t.Error("owned database cleanup", err)
		}
	})
	config = config.Copy()
	config.Database = name
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	content, err := fs.ReadFile(outboxpg.Migrations(), "000001_create_outbox.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, strings.Split(string(content), "-- +migrations Down")[0]); err != nil {
		t.Fatal("existing generic outbox migration", err)
	}
	db := stdlib.OpenDB(*config)
	t.Cleanup(func() { _ = db.Close() })
	backend, err := migrationpg.New(db)
	if err != nil {
		t.Fatal(err)
	}
	backend, err = backend.ForNamespace("identity_outbox")
	if err != nil {
		t.Fatal(err)
	}
	source := CanonicalLifecycleMigrationSource{}
	history, err := source.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	prefix, err := migrations.NewRunner(captchaMigrationPrefix(history[:2]), backend)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := prefix.Up(ctx); err != nil {
		t.Fatal("existing canonical metadata prefix", err)
	}
	if _, err := conn.Exec(ctx, `CREATE TABLE public.test_captcha_prefix(command_id text PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	c, err := NewContributor()
	if err != nil {
		t.Fatal(err)
	}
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
	counts := func(prefixes, bindings, messages int) {
		t.Helper()
		var p, b, m int
		err := conn.QueryRow(ctx, `SELECT (SELECT count(*) FROM public.test_captcha_prefix), (SELECT count(*) FROM public.identity_outbox_bindings), (SELECT count(*) FROM public.outbox_messages)`).Scan(&p, &b, &m)
		if err != nil || p != prefixes || b != bindings || m != messages {
			t.Fatal("transaction left an unexpected prefix/binding/message", p, b, m, err)
		}
	}
	r, spec := canonicalCaptchaSiteFixture(t)
	begin := func(command identity.CommandID) pgx.Tx {
		t.Helper()
		tx, err := conn.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
		if _, err := tx.Exec(ctx, `INSERT INTO public.test_captcha_prefix VALUES($1)`, string(command)); err != nil {
			t.Fatal(err)
		}
		return tx
	}
	tx := begin(r.CommandID)
	if err := persist(tx, r); err == nil {
		t.Fatal("site canonical publication accepted missing retained uniqueness")
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	counts(0, 0, 0)
	runner, err := migrations.NewRunner(source, backend)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runner.Up(ctx); err != nil {
		t.Fatal("existing concurrent canonical index suffix", err)
	}
	tx = begin(r.CommandID)
	if err := persist(tx, r); err != nil {
		t.Fatal("typed site event did not use existing canonical persistence", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	counts(0, 0, 0)
	tx = begin(r.CommandID)
	for range 2 {
		if err := persist(tx, r); err != nil {
			t.Fatal("exact typed site replay changed immutable binding", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	counts(1, 1, 1)
	var payload []byte
	var transport, canonical string
	if err := conn.QueryRow(ctx, `SELECT m.id,m.payload,b.canonical_event_id FROM public.outbox_messages m JOIN public.identity_outbox_bindings b ON b.effect_id=m.id`).Scan(&transport, &payload, &canonical); err != nil {
		t.Fatal(err)
	}
	parsed, err := identity.ParseLifecycleEnvelopeV1(payload)
	if err != nil || parsed.Record() != spec || transport != r.ID || len(transport) != 64 || canonical != string(spec.EventID) {
		t.Fatal("PostgreSQL changed typed payload or distinct original identities", err)
	}
	if _, err := conn.Exec(ctx, `DELETE FROM public.outbox_messages WHERE id=$1`, transport); err != nil {
		t.Fatal(err)
	}
	counts(1, 1, 0)
	independent := func(effect string, event identity.LifecycleEventID) kernel.StagedLifecycle {
		t.Helper()
		fresh := spec
		var err error
		fresh.CommandID, err = identity.NewCommandID()
		if err != nil {
			t.Fatal(err)
		}
		fresh.CorrelationID, fresh.EventID = fresh.CommandID, event
		fresh.AggregateID, err = identity.NewSubjectID()
		if err != nil {
			t.Fatal(err)
		}
		out := r
		out.ID, out.CommandID, out.SubjectID = effect, fresh.CommandID, string(fresh.AggregateID)
		out.CanonicalEnvelope, err = identity.NewLifecycleEnvelopeV1(fresh)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	collision := independent(strings.Repeat("b", 64), spec.EventID)
	tx = begin(collision.CommandID)
	var conflict identity.ConflictError
	if err := persist(tx, collision); !errors.As(err, &conflict) {
		t.Fatal("payload pruning released original canonical event identity", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	counts(1, 1, 0)
	tx, err = conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if err := persist(tx, r); err != nil {
		t.Fatal("pruned original event no longer replays", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	counts(1, 1, 0)
	if _, err := conn.Exec(ctx, `ALTER TABLE public.outbox_messages ADD CONSTRAINT captcha_test_failure CHECK(false) NOT VALID`); err != nil {
		t.Fatal(err)
	}
	event, err := identity.NewLifecycleEventID()
	if err != nil {
		t.Fatal(err)
	}
	fresh := independent(strings.Repeat("c", 64), event)
	tx = begin(fresh.CommandID)
	if err := persist(tx, fresh); err == nil {
		t.Fatal("actual outbox failure was reported successful")
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	counts(1, 1, 0)
	if _, err := conn.Exec(ctx, `ALTER TABLE public.outbox_messages DROP CONSTRAINT captcha_test_failure`); err != nil {
		t.Fatal(err)
	}
	tx = begin(fresh.CommandID)
	if err := persist(tx, fresh); err != nil {
		t.Fatal("rolled-back binding reserved an uncommitted event", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	counts(2, 2, 1)
}
