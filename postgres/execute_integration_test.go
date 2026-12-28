//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	outboxpostgres "github.com/faustbrian/go-transactional-outbox/v2/postgres"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func testExecuteOnlyStore(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	const table = "execution_messages"
	installExecutionFixture(t, ctx, pool)
	config := outboxpostgres.StoreConfig{
		Schema: "relay_fixture", Table: table, MaxClaimAttempts: 2,
		FailureCodes: []outboxpostgres.FailureCode{"full"},
	}
	ddl, err := outboxpostgres.RelayFunctions(config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, `GRANT EXECUTE ON FUNCTION
relay_fixture.execution_messages_claim(integer,text,text,bigint),
relay_fixture.execution_messages_extend(text,text,bigint),
relay_fixture.execution_messages_deliver(text,text),
relay_fixture.execution_messages_retry(text,text,bigint,text),
relay_fixture.execution_messages_dead(text,text,text),
relay_fixture.execution_messages_release(text,text) TO delivery_worker`); err != nil {
		t.Fatal(err)
	}
	var publicFunctions int
	err = pool.QueryRow(ctx, `
 SELECT count(*) FROM pg_proc p
 JOIN pg_namespace n ON n.oid=p.pronamespace
 CROSS JOIN LATERAL aclexplode(COALESCE(p.proacl,acldefault('f',p.proowner))) AS privilege
 WHERE n.nspname='relay_fixture' AND privilege.grantee=0 AND privilege.privilege_type='EXECUTE'`).Scan(&publicFunctions)
	if err != nil || publicFunctions != 0 {
		t.Fatalf("public functions: %d %v", publicFunctions, err)
	}
	cfg := pool.Config()
	cfg.ConnConfig.RuntimeParams["role"] = "delivery_worker"
	runtime, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(runtime.Close)
	ordinary, err := outboxpostgres.NewStore(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	request := outboxpostgres.ClaimRequest{Owner: "jobs", Limit: 1, LeaseDuration: time.Minute}
	_, err = ordinary.Claim(ctx, request)
	var denied *pgconn.PgError
	if !errors.As(err, &denied) || denied.Code != "42501" {
		t.Fatalf("direct claim: %v", err)
	}
	store, err := outboxpostgres.NewFunctionStore(runtime, config)
	if err != nil {
		t.Fatal(err)
	}
	ordered := request
	ordered.Serialization = outboxpostgres.SerializeByTopic
	if _, err = store.Claim(ctx, ordered); !errors.Is(err, outboxpostgres.ErrInvalidSerialization) {
		t.Fatalf("unsupported ordering: %v", err)
	}
	acquire := func() outboxpostgres.LeaseRef {
		claims, claimErr := store.Claim(ctx, request)
		if claimErr != nil || len(claims) != 1 {
			t.Fatalf("acquire: %d %v", len(claims), claimErr)
		}
		return outboxpostgres.LeaseRef{ID: claims[0].Envelope.ID, Token: claims[0].LeaseToken}
	}
	enforceServerLimits(t, ctx, pool, runtime, config, request)
	first := acquire()
	// A clock advance after the first claim cannot authorize any stale transition.
	if _, err = pool.Exec(ctx,
		"UPDATE relay_fixture.execution_messages SET leased_until=clock_timestamp()-interval '1 second' WHERE id=$1", first.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = store.ExtendLease(ctx, first, time.Minute); !errors.Is(err, outboxpostgres.ErrLeaseLost) {
		t.Fatalf("extended expired lease: %v", err)
	}
	if err = store.Retry(ctx, first, 0, nil); !errors.Is(err, outboxpostgres.ErrLeaseLost) {
		t.Fatalf("retried expired lease: %v", err)
	}
	if err = store.DeadLetter(ctx, first, nil); !errors.Is(err, outboxpostgres.ErrLeaseLost) {
		t.Fatalf("terminated expired lease: %v", err)
	}
	if err = store.ReleaseLease(ctx, first); !errors.Is(err, outboxpostgres.ErrLeaseLost) {
		t.Fatalf("released expired lease: %v", err)
	}
	if err = store.MarkDelivered(ctx, first); !errors.Is(err, outboxpostgres.ErrLeaseLost) {
		t.Fatalf("delivered expired lease: %v", err)
	}
	// Isolate the normal lifecycle below from the expiry setup.
	if _, err = pool.Exec(ctx, "UPDATE relay_fixture.execution_messages SET state='pending', lease_owner=NULL, lease_token=NULL, leased_until=NULL, attempts=0 WHERE id=$1", first.ID); err != nil {
		t.Fatal(err)
	}
	first = acquire()
	if _, err = runtime.Exec(ctx, "UPDATE relay_fixture.execution_messages SET attempts=0"); !errors.As(err, &denied) || denied.Code != "42501" {
		t.Fatalf("direct update: %v", err)
	}

	if _, err = store.ExtendLease(ctx, first, time.Minute); err != nil {
		t.Fatal(err)
	}
	if err = store.ReleaseLease(ctx, first); err != nil {
		t.Fatal(err)
	}
	if err = store.MarkDelivered(ctx, first); !errors.Is(err, outboxpostgres.ErrLeaseLost) {
		t.Fatalf("stale: %v", err)
	}
	second := acquire()
	if err = store.Retry(ctx, second, time.Minute, outboxpostgres.FailureCode("full")); err != nil {
		t.Fatal(err)
	}
	third := acquire()
	if err = store.DeadLetter(ctx, third, errors.New("private reason")); err != nil {
		t.Fatal(err)
	}
	again := acquire()
	if again.ID != first.ID || again.Token == first.Token {
		t.Fatal("release lost or token reused")
	}
	if err = store.MarkDelivered(ctx, first); !errors.Is(err, outboxpostgres.ErrLeaseLost) {
		t.Fatalf("previous owner settled a new claim: %v", err)
	}
	if err = store.MarkDelivered(ctx, again); err != nil {
		t.Fatal(err)
	}
	var delivered, retried, dead int
	err = pool.QueryRow(ctx, `SELECT count(*) FILTER(WHERE state='delivered' AND attempts=2),
 count(*) FILTER(WHERE state='pending' AND last_error='full' AND available_at>clock_timestamp()),
 count(*) FILTER(WHERE state='dead' AND last_error='operation failed')
 FROM relay_fixture.execution_messages`).Scan(&delivered, &retried, &dead)
	if err != nil || delivered != 1 || retried != 1 || dead != 1 {
		t.Fatalf("durable states: %d %d %d: %v", delivered, retried, dead, err)
	}
	if _, err = pool.Exec(ctx,
		"UPDATE relay_fixture.execution_messages SET attempts=2, available_at=clock_timestamp() WHERE state='pending'"); err != nil {
		t.Fatal(err)
	}
	if claims, err := store.Claim(ctx, request); err != nil || len(claims) != 0 {
		t.Fatalf("exhausted record got another claim: %d %v", len(claims), err)
	}
	var retired bool
	if err = pool.QueryRow(ctx, "SELECT state='dead' AND last_error='claim attempts exhausted' FROM relay_fixture.execution_messages WHERE id=$1", second.ID).Scan(&retired); err != nil || !retired {
		t.Fatalf("retirement: %v, %v", retired, err)
	}
}

func installExecutionFixture(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	_, err := pool.Exec(ctx, `
 CREATE ROLE delivery_worker NOLOGIN;
 CREATE SCHEMA relay_fixture;
 GRANT USAGE ON SCHEMA relay_fixture TO delivery_worker;
 CREATE TABLE relay_fixture.execution_messages (LIKE outbox_messages INCLUDING ALL);

 REVOKE ALL ON relay_fixture.execution_messages FROM PUBLIC;
 INSERT INTO relay_fixture.execution_messages(id,topic,payload,payload_version,attempts,available_at,created_at)
 SELECT n::text,'jobs','{}',1,0,clock_timestamp()-interval '6 seconds',clock_timestamp()-interval '6 seconds'
 FROM generate_series(1,3) AS n;`)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(cleanup, "DROP SCHEMA relay_fixture CASCADE; DROP ROLE delivery_worker"); err != nil {
			t.Error(err)
		}
	})
}

// Use a client with more permissive limits. Matching configuration cannot
// distinguish local input validation from database enforcement.
func enforceServerLimits(t *testing.T, ctx context.Context, pool, worker *pgxpool.Pool, config outboxpostgres.StoreConfig, request outboxpostgres.ClaimRequest) {
	t.Helper()
	local := config
	local.MaxClaimBatch = 200
	local.MaxLeaseDuration = 24 * time.Hour
	local.MaxRetryDelay = time.Hour
	local.FailureCodes = []outboxpostgres.FailureCode{"full", "client_only"}
	client, err := outboxpostgres.NewFunctionStore(worker, local)
	if err != nil {
		t.Fatal(err)
	}
	oversized := request
	oversized.Limit = 101
	if claims, err := client.Claim(ctx, oversized); err != nil || len(claims) != 0 {
		t.Fatalf("oversized batch: %d %v", len(claims), err)
	}
	oversized = request
	oversized.LeaseDuration = time.Hour
	if claims, err := client.Claim(ctx, oversized); err != nil || len(claims) != 0 {
		t.Fatalf("oversized lease: %d %v", len(claims), err)
	}
	claims, err := client.Claim(ctx, request)
	if err != nil || len(claims) != 1 {
		t.Fatalf("bounded claim: %d %v", len(claims), err)
	}
	ref := outboxpostgres.LeaseRef{ID: claims[0].Envelope.ID, Token: claims[0].LeaseToken}
	if _, err = client.ExtendLease(ctx, ref, time.Hour); !errors.Is(err, outboxpostgres.ErrLeaseLost) {
		t.Fatalf("long extension: %v", err)
	}
	if err = client.Retry(ctx, ref, time.Hour, nil); !errors.Is(err, outboxpostgres.ErrLeaseLost) {
		t.Fatalf("long delay: %v", err)
	}
	code := outboxpostgres.FailureCode("client_only")
	if err = client.Retry(ctx, ref, time.Second, code); !errors.Is(err, outboxpostgres.ErrLeaseLost) {
		t.Fatalf("retry label: %v", err)
	}
	if err = client.DeadLetter(ctx, ref, code); !errors.Is(err, outboxpostgres.ErrLeaseLost) {
		t.Fatalf("terminal label: %v", err)
	}
	var untouched bool
	err = pool.QueryRow(ctx, `SELECT state='leased' AND attempts=1 AND lease_token=$2
 AND leased_until=$3 AND last_error IS NULL
 FROM relay_fixture.execution_messages WHERE id=$1`, ref.ID, ref.Token, claims[0].LeasedUntil).Scan(&untouched)
	if err != nil || !untouched {
		t.Fatalf("bounded claim changed: %v, %v", untouched, err)
	}
	if err = client.ReleaseLease(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, "UPDATE relay_fixture.execution_messages SET attempts=0"); err != nil {
		t.Fatal(err)
	}
}
