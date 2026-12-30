package postgres_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	store "github.com/faustbrian/go-transactional-outbox/v2/postgres"
	"github.com/jackc/pgx/v5"
)

func partitionRequest() store.PartitionClaim {
	at := time.Date(2026, 12, 30, 4, 0, 0, 0, time.UTC)
	return store.PartitionClaim{
		Schema: "public", Table: "retained", Owner: "sender", Limit: 2,
		At: at, ExpiresAt: at.Add(time.Minute), AttemptLimit: 12,
	}
}

func TestPartitionHeadAdmission(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	req := partitionRequest()
	if _, err := store.ClaimPartitionHeads(ctx, nil, req); !errors.Is(err, store.ErrTransactionRequired) {
		t.Fatalf("missing transaction: %v", err)
	}
	tx := &claimQueryFailure{failure: errors.New("connection dropped")}
	for name, change := range map[string]func(*store.PartitionClaim){
		"unsafe table":       func(r *store.PartitionClaim) { r.Table = "mailbox WHERE true" },
		"empty schema":       func(r *store.PartitionClaim) { r.Schema = "" },
		"truncated name":     func(r *store.PartitionClaim) { r.Table = strings.Repeat("x", 64) },
		"empty owner":        func(r *store.PartitionClaim) { r.Owner = "" },
		"broken owner":       func(r *store.PartitionClaim) { r.Owner = "\xff" },
		"large owner":        func(r *store.PartitionClaim) { r.Owner = strings.Repeat("ü", 4097) },
		"missing instant":    func(r *store.PartitionClaim) { r.At = time.Time{} },
		"collapsed expiry":   func(r *store.PartitionClaim) { r.ExpiresAt = r.At.Add(time.Nanosecond) },
		"no attempts":        func(r *store.PartitionClaim) { r.AttemptLimit = 0 },
		"unbounded attempts": func(r *store.PartitionClaim) { r.AttemptLimit = 10001 },
		"empty batch":        func(r *store.PartitionClaim) { r.Limit = 0 },
		"unbounded batch":    func(r *store.PartitionClaim) { r.Limit = 4097 },
	} {
		r := req
		change(&r)
		rows, err := store.ClaimPartitionHeads(ctx, tx, r)
		if rows != nil || !errors.Is(err, store.ErrValueOutsideBounds) {
			t.Fatalf("%s: rows=%v error=%v", name, rows, err)
		}
	}
	if tx.calls != 0 {
		t.Fatal("invalid claim touched the database")
	}
	req.Owner = strings.Repeat("ü", 4096)
	req.Limit = 4096
	req.AttemptLimit = 10000
	if _, err := store.ClaimPartitionHeads(ctx, tx, req); !errors.Is(err, tx.failure) || tx.calls != 1 {
		t.Fatalf("valid claim lost database error: %v", err)
	}
}

type claimQueryFailure struct {
	pgx.Tx
	calls   int
	failure error
}

func (tx *claimQueryFailure) Query(context.Context, string, ...any) (pgx.Rows, error) {
	tx.calls++
	return nil, tx.failure
}
