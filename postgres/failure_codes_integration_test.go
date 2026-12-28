//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/faustbrian/go-transactional-outbox/v2"
	outboxpostgres "github.com/faustbrian/go-transactional-outbox/v2/postgres"
	outboxrelay "github.com/faustbrian/go-transactional-outbox/v2/relay"
	"github.com/jackc/pgx/v5/pgxpool"
)

func testFailureCodes(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	const table = "outbox_diagnostics"
	if _, err := pool.Exec(ctx, "CREATE TABLE outbox_diagnostics (LIKE outbox_messages INCLUDING ALL)"); err != nil {
		t.Fatal(err)
	}
	allowed := []outboxpostgres.FailureCode{"at_capacity", "invalid_job"}
	store, err := outboxpostgres.NewStore(pool, outboxpostgres.StoreConfig{Table: table, FailureCodes: allowed})
	if err != nil {
		t.Fatal(err)
	}
	allowed[0] = "private_cause"

	for _, test := range []struct {
		id        string
		failure   error
		permanent bool
		want      string
	}{
		{"transient", outboxpostgres.FailureCode("at_capacity"), false, "at_capacity"},
		{"terminal", outboxpostgres.FailureCode("invalid_job"), true, "invalid_job"},
		{"private", errors.New("at_capacity"), true, "operation failed"},
		{"unknown", outboxpostgres.FailureCode("private_cause"), false, "operation failed"},
		{"wrapped", fmt.Errorf("private cause: %w", outboxpostgres.FailureCode("invalid_job")), true, "operation failed"},
	} {
		if _, err := pool.Exec(ctx, `
INSERT INTO outbox_diagnostics
    (id, topic, payload, payload_version, available_at, created_at)
VALUES ($1, 'jobs', '{}', 1, now(), now())`, test.id); err != nil {
			t.Fatal(err)
		}
		publisher := integrationPublisherFunc(func(context.Context, outbox.Envelope) error {
			return test.failure
		})
		worker, err := outboxrelay.New(store, publisher, outboxrelay.Config{
			Owner: "jobs", BatchSize: 1, Workers: 1,
			Backoff: func(int) time.Duration { return time.Minute },
			ClassifyError: func(error) outboxrelay.ErrorClass {
				if test.permanent {
					return outboxrelay.ErrorPermanent
				}
				return outboxrelay.ErrorTransient
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		result, err := worker.RunOnce(ctx)
		if err != nil || result.Claimed != 1 || result.DeadLettered+result.Retried != 1 ||
			(result.DeadLettered == 1) != test.permanent {
			t.Fatalf("%s: %+v, %v", test.id, result, err)
		}
		var code string
		var settled bool
		err = pool.QueryRow(ctx, `
SELECT last_error,
       attempts = 1 AND lease_token IS NULL AND leased_until IS NULL AND lease_owner IS NULL AND
       CASE WHEN $2 THEN state = 'dead' AND dead_lettered_at IS NOT NULL
            ELSE state = 'pending' AND available_at > clock_timestamp() AND dead_lettered_at IS NULL END
FROM outbox_diagnostics WHERE id = $1`, test.id, test.permanent).Scan(&code, &settled)
		if err != nil || !settled || code != test.want {
			t.Errorf("%s: got %q, want %q; settled=%t err=%v", test.id, code, test.want, settled, err)
		}
	}
}
