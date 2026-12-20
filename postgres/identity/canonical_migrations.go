package identityoutbox

import (
	"context"
	"embed"
	"io/fs"

	migrations "github.com/faustbrian/go-migrations/v3"
)

//go:embed migrations/*.sql
var canonicalMigrationFiles embed.FS

// CanonicalLifecycleMigrationSource extends the unchanged legacy history with
// bounded metadata DDL and a separate concurrent unique index. Use the existing
// native go-migrations runner and the SAME adapter ledger for fresh and upgrade
// installs; version 3 requires its native no-transaction execution mode. Legacy
// Migrations remains the original transactional history. Load executes no SQL.
type CanonicalLifecycleMigrationSource struct{}

var _ migrations.Source = CanonicalLifecycleMigrationSource{}

// Load returns the complete selected immutable history, including original
// version 1. Never omit or rewrite an applied version when upgrading its ledger.
func (CanonicalLifecycleMigrationSource) Load(ctx context.Context) ([]migrations.Migration, error) {
	if ctx == nil {
		return nil, invalid()
	}
	source, err := migrations.NewFSSource(canonicalEmbeddedSource{}, "migrations")
	if err != nil {
		return nil, invalid()
	}
	return source.Load(ctx)
}

// Only compiler-owned, finite embedded files are adapted here, not untrusted IO.
type canonicalEmbeddedSource struct{}

func (canonicalEmbeddedSource) ReadDir(ctx context.Context, root string, limits migrations.SourceDirectoryLimits) ([]migrations.SourceEntry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	entries, err := fs.ReadDir(canonicalMigrationFiles, root)
	if err != nil {
		return nil, err
	}
	if len(entries) > limits.MaxEntries {
		return nil, migrations.ErrSourceLimit
	}
	result := make([]migrations.SourceEntry, 0, len(entries))
	total := 0
	for _, entry := range entries {
		name := entry.Name()
		if len(name) > limits.MaxNameBytes || len(name) > limits.MaxTotalNameBytes-total {
			return nil, migrations.ErrSourceLimit
		}
		total += len(name)
		result = append(result, migrations.SourceEntry{Name: name, Directory: entry.IsDir()})
	}
	return result, ctx.Err()
}

func (canonicalEmbeddedSource) ReadFile(ctx context.Context, name string, maximum int) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	content, err := canonicalMigrationFiles.ReadFile(name)
	if err != nil {
		return nil, err
	}
	if len(content) > maximum {
		return nil, migrations.ErrInvalidEncoding
	}
	return content, ctx.Err()
}
