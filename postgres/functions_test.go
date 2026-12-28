package postgres_test

import (
	"errors"
	"strings"
	"testing"

	outboxpostgres "github.com/faustbrian/go-transactional-outbox/v2/postgres"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestRelayFunctionConfiguration(t *testing.T) {
	t.Parallel()
	if _, err := outboxpostgres.NewFunctionStore(nil, outboxpostgres.StoreConfig{}); !errors.Is(err, outboxpostgres.ErrPoolRequired) {
		t.Fatalf("nil pool: %v", err)
	}
	for _, cfg := range []outboxpostgres.StoreConfig{
		{Table: strings.Repeat("x", 56)},
		{Schema: strings.Repeat("s", 64)},
		{Table: "unexpected.name"},
		{Schema: "non-default"},
		{MaxClaimBatch: -1},
		{FailureCodes: []outboxpostgres.FailureCode{"not registered"}},
	} {
		if statement, err := outboxpostgres.RelayFunctions(cfg); err == nil || statement != "" {
			t.Errorf("install accepted %+v", cfg)
		}
		if store, err := outboxpostgres.NewFunctionStore(&pgxpool.Pool{}, cfg); err == nil || store != nil {
			t.Errorf("store accepted %+v", cfg)
		}
	}
	if _, err := outboxpostgres.RelayFunctions(outboxpostgres.StoreConfig{}); err != nil {
		t.Fatal(err)
	}
	if _, err := outboxpostgres.NewFunctionStore(&pgxpool.Pool{}, outboxpostgres.StoreConfig{}); err != nil {
		t.Fatal(err)
	}
}
