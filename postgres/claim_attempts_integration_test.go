//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/faustbrian/go-transactional-outbox/v2"
	outboxpostgres "github.com/faustbrian/go-transactional-outbox/v2/postgres"
	outboxrelay "github.com/faustbrian/go-transactional-outbox/v2/relay"
	"github.com/jackc/pgx/v5/pgxpool"
)

func testClaimBudget(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()

	const table = "outbox_claim_budget"
	if _, err := pool.Exec(ctx, "CREATE TABLE outbox_claim_budget (LIKE outbox_messages INCLUDING ALL)"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(cleanup, "DROP TABLE outbox_claim_budget"); err != nil {
			t.Error(err)
		}
	})
	config := outboxpostgres.StoreConfig{Table: table, MaxClaimAttempts: 100}
	store, err := outboxpostgres.NewStore(pool, config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `
INSERT INTO outbox_claim_budget
    (id, topic, payload, payload_version, attempts, available_at, created_at)
VALUES ('last', 'jobs', '{"job":7}', 1, 99, clock_timestamp(), clock_timestamp())`); err != nil {
		t.Fatal(err)
	}
	req := outboxpostgres.ClaimRequest{Owner: "crashed", Limit: 1, LeaseDuration: time.Minute}
	leases, err := store.Claim(ctx, req)
	if err != nil || len(leases) != 1 || leases[0].Envelope.Attempts != 100 {
		t.Fatalf("final allowed claim = %#v, %v", leases, err)
	}
	if _, err = pool.Exec(ctx, "UPDATE outbox_claim_budget SET leased_until=clock_timestamp()-interval '1 second' WHERE id='last'"); err != nil {
		t.Fatal(err)
	}
	restarted, err := outboxpostgres.NewStore(pool, config)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	worker, err := outboxrelay.New(restarted, integrationPublisherFunc(func(context.Context, outbox.Envelope) error {
		calls.Add(1)
		return nil
	}), outboxrelay.Config{Owner: "recovered", BatchSize: 1, Workers: 1, MaxAttempts: 100})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		result, err := worker.RunOnce(ctx)
		if err != nil || result.Claimed != 0 || calls.Load() != 0 {
			t.Fatalf("restart produced %d broker calls; result = %+v, error = %v", calls.Load(), result, err)
		}
	}
	var terminal bool
	if err = pool.QueryRow(ctx, `
SELECT state = 'dead' AND attempts = 100 AND dead_lettered_at IS NOT NULL
       AND lease_owner IS NULL AND lease_token IS NULL AND leased_until IS NULL
       AND delivered_at IS NULL AND last_error = 'claim attempts exhausted'
       AND payload = '{"job":7}'::bytea
FROM outbox_claim_budget WHERE id='last'`).Scan(&terminal); err != nil || !terminal {
		t.Fatalf("retained exhausted message = %t, %v", terminal, err)
	}
	stale := outboxpostgres.LeaseRef{ID: "last", Token: leases[0].LeaseToken}
	if err := store.MarkDelivered(ctx, stale); !errors.Is(err, outboxpostgres.ErrLeaseLost) {
		t.Fatalf("late settlement = %v, want lost lease", err)
	}

	testClaimBatch(t, ctx, pool, restarted)
}

func testClaimBatch(t *testing.T, ctx context.Context, pool *pgxpool.Pool, store *outboxpostgres.Store) {
	t.Helper()

	if _, err := pool.Exec(ctx, `
INSERT INTO outbox_claim_budget
    (id, topic, payload, payload_version, attempts, available_at, created_at)
SELECT id, topic, '{}', 1, attempts, now() + delay, now() + delay
FROM (VALUES
    ('spent', 'one', 100, interval '-4 seconds'),
    ('next', 'one', 0, interval '-3 seconds'),
    ('live', 'two', 99, interval '-2 seconds'),
    ('future', 'three', 100, interval '1 day')
) AS seed(id, topic, attempts, delay) `); err != nil {
		t.Fatal(err)
	}
	request := outboxpostgres.ClaimRequest{
		Owner: "ordered", Limit: 2, LeaseDuration: time.Minute,
		Serialization: outboxpostgres.SerializeByTopic,
	}
	claimOne := func(want string) outboxpostgres.LeaseRef {
		t.Helper()
		rows, err := store.Claim(ctx, request)
		if err != nil || len(rows) != 1 || rows[0].Envelope.ID != want {
			t.Fatalf("want only %s, got %+v, %v", want, rows, err)
		}
		return outboxpostgres.LeaseRef{ID: want, Token: rows[0].LeaseToken}
	}

	// The exhausted head consumes one slot. Its successor must wait for the next snapshot.
	live := claimOne("live")
	next := claimOne("next")
	if err := store.MarkDelivered(ctx, live); err != nil {
		t.Fatalf("final live lease: %v", err)
	}
	if err := store.ReleaseLease(ctx, next); err != nil {
		t.Fatal(err)
	}
	var ok bool
	if err := pool.QueryRow(ctx, `
SELECT count(*) FILTER (WHERE id='spent' AND state='dead' AND attempts=100) = 1
   AND count(*) FILTER (WHERE id='future' AND state='pending' AND attempts=100) = 1
FROM outbox_claim_budget`).Scan(&ok); err != nil || !ok {
		t.Fatalf("eligibility after mixed claim: %v, %v", ok, err)
	}
}
