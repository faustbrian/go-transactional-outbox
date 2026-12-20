package identityoutbox

import (
	"context"
	"io/fs"
	"strings"
	"testing"

	migrations "github.com/faustbrian/go-migrations/v3"
)

func TestCanonicalLifecycleMigrationHistoryKeepsLegacyBootstrap(t *testing.T) {
	legacy, err := fs.ReadDir(Migrations(), ".")
	if err != nil || len(legacy) != 1 || legacy[0].Name() != "000001_identity_lifecycle.sql" {
		t.Fatal("legacy transactional bootstrap changed", err)
	}
	history, err := (CanonicalLifecycleMigrationSource{}).Load(context.Background())
	if err != nil || len(history) != 3 || history[0].Version() != 1 || history[1].Version() != 2 || history[2].Version() != 3 {
		t.Fatal("canonical source is not a complete forward history", err)
	}
	content, _ := fs.ReadFile(Migrations(), legacy[0].Name())
	up := strings.Split(strings.Split(string(content), "-- +migrations Up\n")[1], "-- +migrations Down\n")[0]
	if history[0].UpSQL() != up || history[0].TransactionMode() != migrations.TransactionModeDefault || history[1].TransactionMode() != migrations.TransactionModeDefault || history[2].TransactionMode() != migrations.TransactionModeNone {
		t.Fatal("canonical selection changed original SQL or native execution modes")
	}
	if !strings.Contains(history[1].UpSQL(), "SET LOCAL lock_timeout = '2s'") || !strings.Contains(history[1].UpSQL(), "NOT VALID") || strings.Contains(history[1].UpSQL(), "CREATE UNIQUE INDEX") || !strings.Contains(history[2].UpSQL(), "CREATE UNIQUE INDEX CONCURRENTLY") {
		t.Fatal("canonical metadata/index suffix is not lock-safe")
	}
}
