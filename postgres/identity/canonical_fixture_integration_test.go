//go:build integration

package identityoutbox_test

import (
	"context"
	"io/fs"
	"strings"
	"testing"
	"time"

	auditpg "github.com/faustbrian/go-audit/postgres"
	identity "github.com/faustbrian/go-identity"
	kernel "github.com/faustbrian/go-identity/postgres"
	migrations "github.com/faustbrian/go-migrations/v3"
	migrationpg "github.com/faustbrian/go-migrations/v3/postgres"
	database "github.com/faustbrian/go-postgres"
	identityoutbox "github.com/faustbrian/go-transactional-outbox/postgres/identity"
	outboxpg "github.com/faustbrian/go-transactional-outbox/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

// Test-only original prefix of the same selected source, never alternate SQL.
type canonicalMigrationPrefix []migrations.Migration

func (s canonicalMigrationPrefix) Load(ctx context.Context) ([]migrations.Migration, error) {
	return append([]migrations.Migration(nil), s...), ctx.Err()
}

func canonicalOutboxDatabase(t *testing.T) (context.Context, *database.Pool, func()) {
	t.Helper()
	config := identityoutbox.IdentityTestPostgresConfig(t)
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	t.Cleanup(cancel)
	admin, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal("disposable administrative connection unavailable")
	}
	t.Cleanup(func() {
		bounded, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if admin.Close(bounded) != nil {
			t.Error("owned admin cleanup")
		}
	})
	id, err := identity.NewSubjectID()
	if err != nil {
		t.Fatal(err)
	}
	name := "identity_canonical_outbox_" + string(id)
	quoted := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+quoted); err != nil {
		t.Fatal(err)
	}
	ownedRoles := false
	t.Cleanup(func() {
		bounded, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := admin.Exec(bounded, "DROP DATABASE "+quoted); err != nil {
			t.Error("owned database cleanup")
		}
		if ownedRoles {
			if _, err := admin.Exec(bounded, "DROP ROLE audit_writer, audit_reader, audit_retention"); err != nil {
				t.Error("owned audit role cleanup")
			}
		}
	})
	pool, err := database.Connect(ctx, database.Config{DSN: config.ConnString(), MaxConns: 3, Configure: func(c *database.PoolConfig) error { c.ConnConfig.Database = name; return nil }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		bounded, stop := context.WithTimeout(context.Background(), 3*time.Second)
		defer stop()
		if pool.Close(bounded) != nil {
			t.Error("owned pool cleanup")
		}
	})
	install, err := pool.Raw().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer install.Rollback(ctx)
	if _, err := install.Exec(ctx, auditpg.FreshInstallPreflightSQL()); err != nil {
		t.Fatal(err)
	}
	for _, source := range []fs.FS{auditpg.Migrations(), outboxpg.Migrations()} {
		entries, err := fs.ReadDir(source, ".")
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range entries {
			content, err := fs.ReadFile(source, entry.Name())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := install.Exec(ctx, strings.Split(string(content), "-- +migrations Down")[0]); err != nil {
				t.Fatal("required owned migration", err)
			}
		}
	}
	if err := install.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	ownedRoles = true
	history, err := (kernel.MigrationSource{}).Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range history {
		if _, err := pool.Raw().Exec(ctx, step.UpSQL()); err != nil {
			t.Fatal("kernel migration", err)
		}
	}
	selected := identityoutbox.CanonicalLifecycleMigrationSource{}
	selectedHistory, err := selected.Load(ctx)
	if err != nil {
		t.Fatal(err)
	}
	db := stdlib.OpenDB(*pool.Raw().Config().ConnConfig)
	t.Cleanup(func() { _ = db.Close() })
	backend, err := migrationpg.New(db)
	if err != nil {
		t.Fatal(err)
	}
	backend, err = backend.ForNamespace("identity_outbox")
	if err != nil {
		t.Fatal(err)
	}
	prefix, err := migrations.NewRunner(canonicalMigrationPrefix(selectedHistory[:2]), backend)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := prefix.Up(ctx); err != nil || len(result.Records()) != 2 {
		t.Fatal("canonical transactional metadata install", err)
	}
	return ctx, pool, func() {
		runner, err := migrations.NewRunner(selected, backend)
		if err != nil {
			t.Fatal(err)
		}
		if result, err := runner.Up(ctx); err != nil || len(result.Records()) != 1 {
			t.Fatal("canonical native concurrent index suffix", err)
		}
	}
}
