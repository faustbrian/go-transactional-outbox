//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	store "github.com/faustbrian/go-transactional-outbox/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Only the scheduling columns are shared. The retained original is deliberately
// not an outbox.Envelope and includes an application-owned payload.
func testPartitionLeases(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	req := partitionRequest()
	_, err := pool.Exec(ctx, `
 CREATE TABLE retained (
  id text PRIMARY KEY, partition_key text NOT NULL, created_at timestamptz NOT NULL,
  state text NOT NULL, available_at timestamptz NOT NULL, lease_owner text, lease_expires_at timestamptz,
  fencing_token bigint NOT NULL, attempt_count integer NOT NULL, updated_at timestamptz NOT NULL,
  payload jsonb NOT NULL
 )`)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(cleanup, "DROP TABLE retained"); err != nil {
			t.Error(err)
		}
	})
	// z precedes i despite its larger ID. It wins the due-time tie with m,
	// but j is already overdue. Select j then z, and return z before j.
	_, err = pool.Exec(ctx, `
 INSERT INTO retained VALUES
 ('b','delayed',$1,'pending',$1::timestamptz+interval '1 microsecond',NULL,NULL,0,0,$1,'{}'),
 ('c','delayed',$1,'pending',$1,NULL,NULL,0,0,$1,'{}'),
 ('d','exhausted',$1,'leased',$1,'lost',$1,12,12,$1,'{}'),
 ('e','exhausted',$1,'pending',$1,NULL,NULL,0,0,$1,'{}'),
 ('f','running',$1,'leased',$1,'active',$1::timestamptz+interval '1 minute',2,2,$1,'{}'),
 ('g','running',$1,'pending',$1,NULL,NULL,0,0,$1,'{}'),
 ('z','due',$1::timestamptz-interval '2 seconds','pending',$1,NULL,NULL,0,0,$1,'{"kind":"receipt"}'),
 ('i','due',$1,'pending',$1,NULL,NULL,0,0,$1,'{}'),
 ('j','expired',$1,'leased',$1,'previous',$1::timestamptz-interval '1 microsecond',11,11,$1,'{}'),
 ('k','expired',$1,'pending',$1,NULL,NULL,0,0,$1,'{}'),
 ('l','terminal',$1,'published',$1,NULL,NULL,1,1,$1,'{}'),
 ('m','terminal',$1,'pending',$1,NULL,NULL,0,0,$1,'{}')`, req.At)
	if err != nil {
		t.Fatal(err)
	}
	for _, owner := range []string{"suppress", "rewrite"} {
		probe := req
		probe.Owner = owner
		testIncompletePartitionBatch(t, ctx, pool, probe)
	}
	first := partitionTx(t, ctx, pool)
	ids := partitionIDs(t, ctx, first, req)
	if !slices.Equal(ids, []string{"z", "j"}) {
		t.Fatalf("first batch=%v", ids)
	}
	// A competing transaction can use another partition, but not a successor
	// in either locked partition. Fail promptly if it waits on the first owner.
	competitor := partitionTx(t, ctx, pool)
	if _, err := competitor.Exec(ctx, "SET LOCAL lock_timeout='2s'"); err != nil {
		t.Fatal(err)
	}
	req.Owner = "competitor"
	if got := partitionIDs(t, ctx, competitor, req); !slices.Equal(got, []string{"m"}) {
		t.Fatalf("crossed a blocked head: %v", got)
	}
	if err := competitor.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := first.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	// Selection is by due time, then creation/id, not the result order.
	req.Limit = 1
	retry := partitionTx(t, ctx, pool)
	if got := partitionIDs(t, ctx, retry, req); !slices.Equal(got, []string{"j"}) {
		t.Fatalf("rolled-back earliest due head = %v", got)
	}
	if err := retry.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var correct bool
	if err := pool.QueryRow(ctx, `SELECT lease_owner=$1 AND fencing_token=12 AND attempt_count=12 AND lease_expires_at=$2 AND updated_at=$3
 FROM retained WHERE id='j'`, req.Owner, req.ExpiresAt, req.At).Scan(&correct); err != nil || !correct {
		t.Fatalf("last permitted reclaim not durable: %v, %v", correct, err)
	}
	req.At = req.ExpiresAt
	req.ExpiresAt = req.At.Add(time.Minute)
	req.Limit = 4096
	last := partitionTx(t, ctx, pool)
	if got := partitionIDs(t, ctx, last, req); !slices.Equal(got, []string{"z", "b", "f", "m"}) {
		t.Fatalf("at expiry: %v", got)
	}
	if err := last.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var blocked int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM retained WHERE state='leased' AND attempt_count=12
 AND fencing_token=12 AND id IN ('d','j')`).Scan(&blocked); err != nil || blocked != 2 {
		t.Fatalf("exhausted heads changed: %d, %v", blocked, err)
	}
}

// A suppressed write changes the count; a changed owner does not.
// Both must reject the entire batch, including successful updates.
func testIncompletePartitionBatch(t *testing.T, ctx context.Context, pool *pgxpool.Pool, req store.PartitionClaim) {
	t.Helper()
	stale := partitionTx(t, ctx, pool)
	if _, err := stale.Exec(ctx, `
 CREATE FUNCTION skip_publication() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN
  IF OLD.id='j' THEN
   IF NEW.lease_owner='suppress' THEN RETURN NULL; END IF;
   NEW.lease_owner:='different';
  END IF;
  RETURN NEW;
 END; $$;
 CREATE TRIGGER skip_one BEFORE UPDATE ON retained FOR EACH ROW EXECUTE FUNCTION skip_publication()`); err != nil {
		t.Fatal(err)
	}
	records, err := store.ClaimPartitionHeads(ctx, stale, req)
	if err != nil {
		t.Fatal(err)
	}
	defer records.Close()
	var proofs []bool
	for records.Next() {
		var applied bool
		if err := records.Scan(nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, &applied); err != nil {
			t.Fatal(err)
		}
		proofs = append(proofs, applied)
	}
	if err := records.Err(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(proofs, []bool{false, false}) {
		t.Fatalf("incomplete batch omitted or accepted for %s: %v", req.Owner, proofs)
	}
	if err := stale.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM retained WHERE lease_owner=$1", req.Owner).Scan(&count); err != nil || count != 0 {
		t.Fatalf("rejected batch admitted work: %d, %v", count, err)
	}
}

func partitionTx(t *testing.T, ctx context.Context, pool *pgxpool.Pool) pgx.Tx {
	t.Helper()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := tx.Rollback(cleanup); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			t.Error(err)
		}
	})
	return tx
}

func partitionIDs(t *testing.T, ctx context.Context, tx pgx.Tx, req store.PartitionClaim) []string {
	t.Helper()
	result, err := store.ClaimPartitionHeads(ctx, tx, req)
	if err != nil {
		t.Fatal(err)
	}
	defer result.Close()
	var ids []string
	for result.Next() {
		var id, state string
		var owner *string
		var lease *time.Time
		var token int64
		var attempts int32
		var payload []byte
		var confirmed bool
		if err := result.Scan(&id, nil, nil, &state, nil, &owner, &lease, &token, &attempts, nil, &payload, &confirmed); err != nil {
			t.Fatal(err)
		}
		if !confirmed {
			t.Fatalf("claim skipped %s", id)
		}
		if id == "j" && (state != "leased" || owner == nil || *owner != "previous" || lease == nil || token != 11 || attempts != 11) {
			t.Fatal("missing pre-reclaim proof")
		}
		if id == "z" && (state != "pending" || string(payload) != "{\"kind\": \"receipt\"}") {
			t.Fatal("original payload lost")
		}
		ids = append(ids, id)
	}
	if err := result.Err(); err != nil {
		t.Fatal(err)
	}
	return ids
}
