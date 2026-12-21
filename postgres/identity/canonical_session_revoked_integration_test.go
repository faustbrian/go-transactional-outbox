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

// This exercises the actual adapter insert/binding owner with synthetic event
// metadata only. It does not construct Work authority or mutate a session.
func TestCanonicalSessionRevokedNativePersistence(t *testing.T) {
	ctx, conn := sessionRevokedOutboxDatabase(t)
	c, err := NewContributor()
	if err != nil {
		t.Fatal(err)
	}
	r, spec := canonicalSessionRevokedFixture(t)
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
		return tx
	}
	counts := func(messages, bindings int) {
		t.Helper()
		var gotMessages, gotBindings int
		if err := conn.QueryRow(ctx, `SELECT (SELECT count(*) FROM public.outbox_messages),(SELECT count(*) FROM public.identity_outbox_bindings)`).Scan(&gotMessages, &gotBindings); err != nil || gotMessages != messages || gotBindings != bindings {
			t.Fatal("native session event persistence counts", gotMessages, gotBindings, err)
		}
	}
	tx := begin()
	if err := persist(tx, r); err != nil {
		t.Fatal("valid session metadata was not inserted", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	counts(0, 0)
	tx = begin()
	if err := persist(tx, r); err != nil {
		t.Fatal(err)
	}
	if err := persist(tx, r); err != nil {
		t.Fatal("same-transaction exact replay", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	counts(1, 1)
	var transport, canonical, key string
	var payload []byte
	if err := conn.QueryRow(ctx, `SELECT m.id,b.canonical_event_id,m.idempotency_key,m.payload FROM public.outbox_messages m JOIN public.identity_outbox_bindings b ON b.effect_id=m.id`).Scan(&transport, &canonical, &key, &payload); err != nil || transport != r.ID || canonical != string(spec.EventID) || key != canonical {
		t.Fatal("native persistence changed original event identities", err)
	}
	parsed, err := identity.ParseLifecycleEnvelopeV1(payload)
	if err != nil || parsed.Record() != spec {
		t.Fatal("native insert changed the exact session envelope", err)
	}
	tx = begin()
	if err := persist(tx, r); err != nil {
		t.Fatal("committed exact replay", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	counts(1, 1)
	// Prune only this disposable generic message; the retained adapter binding
	// must still prevent a second insertion of the same original event.
	if _, err := conn.Exec(ctx, `DELETE FROM public.outbox_messages WHERE id=$1`, r.ID); err != nil {
		t.Fatal(err)
	}
	tx = begin()
	if err := persist(tx, r); err != nil {
		t.Fatal("retained exact replay after payload pruning", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	counts(0, 1)
	changed := r
	changed.ID = strings.Repeat("d", 64)
	tx = begin()
	if err := persist(tx, changed); !errors.As(err, new(identity.ConflictError)) {
		t.Fatal("retained event identity permitted another transport binding", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	counts(0, 1)
}

func sessionRevokedOutboxDatabase(t *testing.T) (context.Context, *pgx.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	config := IdentityTestPostgresConfig(t)
	admin, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		bounded, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if err := admin.Close(bounded); err != nil {
			t.Error(err)
		}
	})
	id, err := identity.NewSubjectID()
	if err != nil {
		t.Fatal(err)
	}
	name := pgx.Identifier{"outbox_session_revoked_" + string(id)}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		bounded, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := admin.Exec(bounded, "DROP DATABASE "+name); err != nil {
			t.Error(err)
		}
	})
	config.Database = "outbox_session_revoked_" + string(id)
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		bounded, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if err := conn.Close(bounded); err != nil {
			t.Error(err)
		}
	})
	base, err := fs.ReadFile(outboxpg.Migrations(), "000001_create_outbox.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, strings.Split(string(base), "-- +migrations Down")[0]); err != nil {
		t.Fatal(err)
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
	runner, err := migrations.NewRunner(CanonicalLifecycleMigrationSource{}, backend)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runner.Up(ctx); err != nil {
		t.Fatal(err)
	}
	return ctx, conn
}
