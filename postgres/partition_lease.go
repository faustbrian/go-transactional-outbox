package postgres

import (
	"context"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

// PartitionClaim requests exclusive, ordered work on an application-owned event
// table. This is not a Store.Claim request: exhausted heads remain in place.
type PartitionClaim struct {
	// Schema and Table are explicit unquoted lower-case PostgreSQL identifiers.
	Schema string
	Table  string
	// Owner is a nonempty worker label of at most 4096 Unicode characters.
	Owner string
	// Limit bounds distinct partitions per call (1 through 4096).
	Limit int
	// AttemptLimit is the largest attempt count after acquisition (1 through 10000).
	AttemptLimit int
	// At and ExpiresAt are application times, truncated to UTC microseconds.
	// Use the same clock for durable transitions and a strictly later expiry.
	At        time.Time
	ExpiresAt time.Time
}

// ClaimPartitionHeads leases at most one due original per partition in tx.
// It returns the pre-claim columns in physical order followed by batch_applied,
// the same success flag on every row. A false flag invalidates the entire batch.
// Decode and validate the originals,
// close rows and check rows.Err before committing. Roll back the entire
// transaction on any failure. Do not send until commit succeeds.
//
// The caller owns the transaction, rows and all I/O deadlines. Use a short
// read-committed write transaction, a keyed table with immutable partition and
// creation facts, and the retained-event layout documented in docs/postgresql.md.
// Later inserts must not precede an active head. The caller implements fenced
// settlement and handles expired final attempts; this function never skips
// exhausted heads, marks records dead, or retries a transaction.
func ClaimPartitionHeads(ctx context.Context, tx pgx.Tx, req PartitionClaim) (pgx.Rows, error) {
	if tx == nil {
		return nil, ErrTransactionRequired
	}
	req.At = req.At.UTC().Truncate(time.Microsecond)
	req.ExpiresAt = req.ExpiresAt.UTC().Truncate(time.Microsecond)
	if !req.valid() {
		return nil, fmt.Errorf("outbox/postgres: partition claim: %w", ErrValueOutsideBounds)
	}
	table := sanitizeTable(req.Schema, req.Table)
	return tx.Query(ctx, fmt.Sprintf(partitionClaimSQL, table), req.At, req.AttemptLimit, req.Limit, req.Owner, req.ExpiresAt)
}

func (r PartitionClaim) valid() bool {
	return len(r.Schema) <= 63 && len(r.Table) <= 63 && plainIdentifier.MatchString(r.Schema) && plainIdentifier.MatchString(r.Table) &&
		r.Owner != "" && len(r.Owner) <= 4096*utf8.UTFMax && utf8.ValidString(r.Owner) &&
		!strings.ContainsRune(r.Owner, 0) && utf8.RuneCountInString(r.Owner) <= 4096 &&
		r.Limit > 0 && r.Limit <= 4096 && r.AttemptLimit > 0 && r.AttemptLimit <= maximumClaimAttempts &&
		!r.At.IsZero() && !r.ExpiresAt.IsZero() && r.ExpiresAt.After(r.At)
}

// Compute active heads before checking readiness or locks. SKIP LOCKED applies
// to those heads, not to the underlying ordered set. The locked row's own
// eligibility is rechecked if another transaction changed it since selection.
// Validate every RETURNING result and its total count once. Use a scalar
// subquery: a join can rescan the transition batch once per locked event.
const partitionClaimSQL = `
WITH heads AS MATERIALIZED (
 SELECT DISTINCT ON (partition_key) partition_key, id
 FROM %[1]s
 WHERE state IN ('pending','leased')
 ORDER BY partition_key, created_at, id
), locked AS MATERIALIZED (
 SELECT e.*
 FROM %[1]s AS e
 JOIN heads AS h ON h.id=e.id AND h.partition_key=e.partition_key
 WHERE ((e.state='pending' AND e.available_at <= $1)
      OR (e.state='leased' AND e.lease_expires_at <= $1))
   AND e.attempt_count < $2
 ORDER BY CASE WHEN e.state='leased' THEN e.lease_expires_at ELSE e.available_at END,
          e.created_at, e.id
 LIMIT $3
 FOR UPDATE OF e SKIP LOCKED
), changed AS (
 UPDATE %[1]s AS e
 SET state='leased', lease_owner=$4, lease_expires_at=$5,
     fencing_token=h.fencing_token+1, attempt_count=h.attempt_count+1, updated_at=$1
 FROM locked AS h
 WHERE e.id=h.id AND e.state=h.state
   AND e.lease_owner IS NOT DISTINCT FROM h.lease_owner
   AND e.lease_expires_at IS NOT DISTINCT FROM h.lease_expires_at
   AND e.fencing_token=h.fencing_token AND e.attempt_count=h.attempt_count
   AND e.updated_at=h.updated_at AND e.available_at=h.available_at
 RETURNING (e.id=h.id AND e.state='leased' AND e.lease_owner=$4
       AND e.lease_expires_at=$5 AND e.updated_at=$1
       AND e.fencing_token=h.fencing_token+1 AND e.attempt_count=h.attempt_count+1) IS TRUE AS applied
)
SELECT h.*,
       (SELECT count(*)=(SELECT count(*) FROM locked) AND bool_and(applied) FROM changed)
           AS batch_applied
FROM locked AS h
ORDER BY h.created_at, h.id`
