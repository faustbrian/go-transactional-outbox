package postgres

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

// NewFunctionStore runs the six relay operations through the functions emitted
// by RelayFunctions. It never installs them. Other Store operations still use
// direct SQL and require their own privileges. Only unordered claims are supported.
func NewFunctionStore(pool *pgxpool.Pool, config StoreConfig) (*Store, error) {
	store, err := NewStore(pool, config)
	if err != nil {
		return nil, err
	}
	table, err := functionTable(config)
	if err != nil {
		return nil, err
	}
	store.calls = &relayCalls{
		claim:   table.call("claim", 4),
		deliver: table.call("deliver", 2),
		extend:  table.call("extend", 3),
		retry:   table.call("retry", 4),
		dead:    table.call("dead", 3),
		release: table.call("release", 2),
	}
	return store, nil
}

type relayCalls struct {
	claim, deliver, extend, retry, dead, release string
}

type functionTableName struct {
	schema string
	table  string
}

var plainIdentifier = regexp.MustCompile("^[a-z_][a-z0-9_]*$")

func functionTable(config StoreConfig) (functionTableName, error) {
	schema := config.Schema
	if schema == "" {
		schema = "public"
	}
	table := config.Table
	if table == "" {
		table = "outbox_messages"
	}
	// Leave room for the longest operation suffix without PostgreSQL truncation.
	if len(schema) > 63 || len(table) > 55 || !plainIdentifier.MatchString(schema) || !plainIdentifier.MatchString(table) {
		return functionTableName{}, fmt.Errorf("outbox/postgres: relay function name: %w", ErrValueOutsideBounds)
	}
	return functionTableName{schema: schema, table: table}, nil
}

func (table functionTableName) name(operation string) string {
	return sanitizeTable(table.schema, table.table+"_"+operation)
}

func (table functionTableName) call(operation string, count int) string {
	args := make([]string, count)
	for n := range args {
		args[n] = "$" + strconv.Itoa(n+1)
	}
	return "SELECT * FROM " + table.name(operation) + "(" + strings.Join(args, ", ") + ")"
}

// RelayFunctions returns installation SQL for a trusted migration owner. Execute
// all statements in one transaction in a trusted schema, then grant EXECUTE
// only to the publisher. Use the same immutable StoreConfig as NewFunctionStore.
// Installations capture limits and allowed error labels; regenerate and review
// the SQL when those settings change. Functions are created, never replaced.
func RelayFunctions(config StoreConfig) (string, error) {
	store, err := newStore(nil, config)
	if err != nil {
		return "", err
	}
	table, err := functionTable(config)
	if err != nil {
		return "", err
	}

	var ddl strings.Builder
	table.writeFunction(&ddl, "claim", "integer, text, text, bigint", claimOutput, store.functionClaim())
	table.writeFunction(&ddl, "deliver", "text, text", "SETOF boolean", store.deliverSQL()+" RETURNING true")
	table.writeFunction(&ddl, "extend", "text, text, bigint", "SETOF timestamptz",
		store.extendSQL(fmt.Sprintf(" AND $3 BETWEEN 1 AND %d", store.maxLeaseDuration.Microseconds())))
	table.writeFunction(&ddl, "retry", "text, text, bigint, text", "SETOF boolean",
		store.retrySQL()+" AND $3 BETWEEN 0 AND "+strconv.FormatInt(store.maxRetryDelay.Microseconds(), 10)+store.failurePredicate("$4")+" RETURNING true")
	table.writeFunction(&ddl, "dead", "text, text, text", "SETOF boolean",
		store.deadSQL()+store.failurePredicate("$3")+" RETURNING true")
	table.writeFunction(&ddl, "release", "text, text", "SETOF boolean", store.releaseSQL()+" RETURNING true")
	return ddl.String(), nil
}

const claimOutput = `TABLE (
    id text, topic text, payload bytea, payload_version integer, metadata jsonb,
    ordering_key text, idempotency_key text, attempts integer, available_at timestamptz,
    created_at timestamptz, lease_owner text, lease_token text, leased_until timestamptz
)`

func (table functionTableName) writeFunction(ddl *strings.Builder, operation, arguments, result, query string) {
	signature := table.name(operation) + "(" + arguments + ")"
	fmt.Fprintf(ddl, `CREATE FUNCTION %s
RETURNS %s
LANGUAGE sql VOLATILE STRICT SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $relay$%s
$relay$;
REVOKE ALL ON FUNCTION %s FROM PUBLIC;

`, signature, result, query, signature)
}

func (s *Store) functionClaim() string {
	// The execute role cannot raise the migration owner's batch or retry budget.
	bound := fmt.Sprintf(`CASE WHEN $1 BETWEEN 1 AND %d
        AND octet_length($2) BETWEEN 1 AND %d
        AND octet_length($3) BETWEEN 1 AND %d
        AND $4 BETWEEN 1 AND %d THEN $1 ELSE 0 END`, s.maxClaimBatch, maxIdentifierBytes, maxIdentifierBytes, s.maxLeaseDuration.Microseconds())
	return s.claimSQL("", bound, strconv.Itoa(s.maxClaimAttempts))
}

func (s *Store) failurePredicate(argument string) string {
	// newStore has already restricted each public code to lowercase identifier bytes.
	literals := []string{"''", "'operation failed'"}
	for _, code := range s.failureCodes {
		literals = append(literals, "'"+code.Error()+"'")
	}
	return " AND " + argument + " IN (" + strings.Join(literals, ", ") + ")"
}
