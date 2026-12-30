# PostgreSQL Schema And Operations

[Documentation map](index.md) · [Repository README](../README.md)
[Next: API Reference](api.md)

## Migrations

`postgres.Migrations()` returns an `fs.FS` containing one canonical
`000001_create_outbox.sql` file with `-- +migrations Up` and
`-- +migrations Down` sections. A migration runner, including
`migrations`, can consume that filesystem without exposing runner-specific
types through the package API.

The initial schema creates `outbox_messages`, its hot-set and retention
indexes, and immutable `outbox_replay_audit` rows. Apply migrations before
constructing a writer or relay store. Schema and delivery-semantics changes are
SemVer-sensitive public contracts.

The embedded SQL targets `public.outbox_messages` and
`public.outbox_replay_audit`. `WriterConfig` and `StoreConfig` can select a
different schema or message table, but the application then owns an equivalent
versioned migration. Keep the replay audit table in the selected schema, retain
all constraints and indexes, and test every transition against that layout.
Configuration does not rewrite embedded migration SQL.

## States and important columns

- `pending`: eligible after `available_at`; no lease or terminal timestamp.
- `leased`: owner, opaque token, and expiry are all present.
- `delivered`: `delivered_at` is present and lease fields are clear.
- `dead`: `dead_lettered_at` is present and lease fields are clear.

Database constraints reject inconsistent state-field combinations, attempts
outside 0–10,000, empty identifiers/topics, invalid payload versions, payloads
larger than 1 MiB, non-object metadata, non-string metadata values, encoded metadata
larger than 128 KiB, lease and audit identifiers larger than 255 bytes, replay
reasons larger than 4096 bytes, failure diagnostics larger than 4096 bytes,
non-finite message or replay-audit timestamps, and timestamps outside envelope
years 0000–9999. The writer performs matching actual-value validation before
SQL even when application limits are broader.

By default, Claim increments attempts with saturation at 10,000. This keeps the relay's
absolute policy ceiling aligned with direct SQL while leaving a boundary row
claimable for delivery or dead-letter transition.

## Indexes

- `outbox_messages_claim_idx`: available/created/ID order for the non-terminal
  hot set.
- `outbox_messages_lease_expiry_idx`: expired lease recovery.
- `outbox_messages_ordering_idx`: non-empty ordering-key serialization.
- delivered and dead retention indexes: bounded terminal maintenance.
- partial unique idempotency index: non-empty writer keys only.

Keep pending and leased rows a small fraction of retained history. Monitor
query plans and vacuum behavior at representative backlog sizes.

Integration tests inspect claim, delivered-retention, and dead-retention plans
at empty, normal 150-row, and large terminal-heavy 40,100-row sizes. Sequential
scans are valid for empty and small tables. At large size all three queries
must avoid a sequential scan and use their matching partial index on every
supported PostgreSQL major.

## Claim coordination

Use `StoreConfig.MaxClaimAttempts` when a crash after the last permitted
acquisition must not give the publisher another attempt. Count each lease,
including leases released without publishing. For example, with a cap of 100,
a message at 99 can still be delivered on lease 100. If that lease expires or
is released, the next eligible claim marks the row dead, clears its lease and
records `claim attempts exhausted`. This requires permission to update the
dead-letter fields. It does not require a migration.

Set the same cap on every claimant. The store counts existing attempts, not
just those since configuration changed. Stop uncapped claimers before enabling
the limit. The relay's `MaxAttempts` decides when a reported publication
failure is terminal; it does not prevent reclaim after a crash. Set both
limits to the same value to use one budget.

Exhausted rows count toward the claim limit, but not toward returned leases
or relay failure counts. A poll can return no work even as it retires rows.
Inspect dead messages to find them. A serialized successor can be claimed
on a later poll, not in the snapshot that retires its predecessor.

Claims run as one SQL statement using `FOR UPDATE SKIP LOCKED`. Concurrent relay
instances obtain disjoint records without a coordinator. Scoped ordering adds
a correlated earliest-non-terminal predicate before locking; it does not add a
global lock.

`SKIP LOCKED` is intentionally not strict FIFO fairness. A row lock can make
the oldest candidate temporarily invisible while later rows are claimed; the
oldest row becomes eligible again after lock release. Table-level lock
acquisition is not skipped. Configured `lock_timeout`, `statement_timeout`, or
context deadlines therefore surface as claim errors without a partial lease.
The integration suite asserts PostgreSQL codes `55P03` and `57014` for the two
server timeout modes.

Claims execute under READ COMMITTED by default and are also valid as single
statements under SERIALIZABLE. PostgreSQL serialization or deadlock errors are
returned to the caller; the library does not hide them with an internal retry
that could multiply polling or publisher retry policy. Live SQLSTATE `40001`
and `40P01` cases prove a losing caller-owned application/outbox transaction
rolls back both records atomically.

Lease deadlines use the database clock. Late updates require the original
token and affect exactly one still-leased row or return `ErrLeaseLost`.
Retry accepts a bounded duration and adds it to `clock_timestamp()` inside the
token-qualified update. A relay host clock skewed by 24 hours therefore still
schedules a 30-second policy delay for approximately 30 seconds.

## Retained partition heads

Use `postgres.ClaimPartitionHeads` only with a caller-owned event table
that already keeps its own payload, attempt count and numeric fence. It
does not install a migration or change the contract of `Store.Claim`.
Do not point the ordinary relay or its administrative functions at these rows.

The table must have immutable `id`, `partition_key` and `created_at` facts
(only the ID must be unique), non-null `state`, `available_at`, `updated_at`,
`attempt_count` (integer) and `fencing_token` (bigint). Use `timestamptz` for times,
a text `lease_owner` and a `lease_expires_at` timestamp, both null unless leased.
The application owns the rest of the columns, including the original body.
Require nonnegative counters with room for one increment, immutable partition
membership, and no inserts before an existing active head. The claiming role
must see every active row and be allowed to lock and update it. Do not use
filters, rules or triggers that hide or rewrite an active predecessor.

The first pending or leased row by creation time and ID blocks the partition
even when delayed, still owned, locked or out of attempts. Locking skips the
partition, never just the predecessor. At the exact availability or expiry
instant the head is due, provided its attempts are below the supplied ceiling.
The earliest due partitions win a limited batch, with creation time and ID as
ties. Acquisition increments both counters, sets the owner and expiry, changes
the state to leased and records the supplied instant as the update time.

In one short read-committed write transaction with an I/O deadline:

1. Call `ClaimPartitionHeads` at most once per batch. Read all **original** row
   columns in table order, then the extra Boolean `batch_applied`. Results are
   ordered by creation time and ID, not by due time. Match the retained schema
   exactly and check the receipt on every row. It is false on the whole batch
   if even one selected transition is missing or returns a contradictory lease.
2. Validate every original and derive its new proof before committing. Close
   the rows, check the final error and roll back the whole transaction on any
   mismatch, decoding error or cancellation. Never expose a partial batch.
3. Publish only after a successful commit. A lost commit acknowledgement is
   not proof of rollback. On renewal and settlement compare the original
   facts, owner, numeric fence and **exact** current expiry under the same
   application rules. Do not retry an uncertain settlement blindly.

An expired lease on its last attempt continues to block its partition. The
application owns reconciliation of such heads. Before switching claimers, stop
the previous owners and verify retained rows and leases. Never run two
different settlement protocols on the same table.

## Retention and archival

Pruning is intentionally limited to delivered or dead rows older than a
supplied cutoff through separate APIs. Never delete pending or leased rows,
even when they appear old. Retaining or archiving dead letters preserves
incident evidence; deleting them also removes their replay source.

Use `ArchiveAndPruneDelivered` when policy requires archive-before-delete. It
locks a bounded terminal batch with `SKIP LOCKED`, calls the supplied archive
hook while the transaction remains open, and deletes only after success.
Archive implementations must deduplicate by envelope ID because a successful
archive followed by an ambiguous PostgreSQL commit can repeat the hook.

Use `PruneDelivered` only when direct permanent deletion is intentional.
The parallel dead-letter APIs are `ArchiveAndPruneDead` and `PruneDead`.

Both paths use a strict timestamp `< cutoff`. Locked candidates are skipped,
archive and replay serialize through row locks, and long snapshots can retain
dead tuples until they end. Keep maintenance batches short, monitor
`n_dead_tup`, transaction age, and autovacuum progress, then use normal
`VACUUM (ANALYZE)` after clearing a transaction-age incident. The recovery
suite exercises the long-snapshot visibility boundary and a subsequent
VACUUM.

Replay and archive own explicit transactions. Their deferred rollback uses a
detached five-second deadline so caller cancellation does not suppress cleanup
and a network partition cannot leave the cleanup call unbounded.

## Partitioning

The embedded schema is deliberately unpartitioned. Start with that table and
the partial indexes above. Consider time-based partitions only when retained
terminal history, vacuum cost, or maintenance windows justify the operational
burden.

Partition boundaries must not allow dropping a partition containing pending,
leased, or retained dead records. A custom partitioned table is an
application-owned schema and is outside the embedded migration guarantee;
route and verify every supported state transition and replay-audit operation
against its partition keys before adopting it.

## Timeouts and connections

Use primary read-write connections. `Store.Ping` checks both
`transaction_read_only` and `pg_is_in_recovery()` so relay readiness rejects a
read-only route with `ErrNotWritable`; a mere TCP/SQL round trip is not enough.
Configure context deadlines plus sensible PostgreSQL `statement_timeout` and
`lock_timeout` values at the application boundary. Do not run writers or
relays against replicas or read-only sessions.

Pool sizing must account for relay worker concurrency, application
transactions, and administrative operations. Workers publish outside a
database transaction; leases bound recovery if publication stalls.

## Publish with function grants only

Use this route when a publisher must not read or update the message table
directly. The publication role can still read every job it claims, extend
leases and decide outcomes. Only give these operations to a trusted relay.
The application that accepts jobs keeps its existing transaction and grants.

1. Choose a trusted schema, a trusted table owner and a table using the
   outbox schema. Keep the owner separate from the publisher. Use simple
   lowercase identifiers (letters, digits and underscores, not starting
   with a digit). The table name can be at most 55 bytes.
2. Generate SQL with `postgres.RelayFunctions(config)`. Review and install the
   complete output as one transaction owned by the migration role. Each
   function fixes its search path and revokes public execution. Do not grant
   default execution to other roles. Keep the schema and referenced objects
   writable only by trusted owners.
3. Grant the publisher schema usage and execution of just the six functions.
   For a table named `jobs`, the names are `jobs_claim`, `jobs_extend`,
   `jobs_deliver`, `jobs_retry`, `jobs_dead` and `jobs_release`.
4. Call `postgres.NewFunctionStore(pool, config)` and pass the store to the
   relay. Only unordered claims are supported. Other operations such as
   administrative replay, backlog and inspection still require separate
   permissions. Use a separate administrative connection for those tasks.

Use the same settings for installation and runtime. The claim budget and
batch, lease and retry ceilings are captured when generating the functions,
as are the public diagnostic labels. A larger client limit cannot raise a
database limit. Stop publishers before changing these settings. Replace the
six signatures in one migration transaction, reapply the grants and test
with the intended runtime role before resuming. No message is moved by the
installation. Leases and pending retries survive removing the functions.

### Cost of the function boundary

I compared the six calls above to the same direct store on PostgreSQL 18.3
in a disposable local container. Both used the same role for timing to
isolate the extra call. Authorization was checked separately as an
execute-only role. The standard table had 24,000 jobs (768-byte payloads,
22,800 delivered, 800 scheduled an hour ahead, 400 due), the standard
indexes and fresh statistics. This is a single warm connection with no
other workers, not a production throughput estimate.

| Operation | Direct median | Function median | Direct / function shared hits |
| --- | ---: | ---: | ---: |
| Claim one | 73 µs | 150 µs | 20 / 38 |
| Extend | 67 µs | 84 µs | 17 / 18 |
| Deliver | 62 µs | 70 µs | 14 / 15 |
| Retry | 70 µs | 74 µs | 15 / 15 |
| Dead letter | 62 µs | 72 µs | 14 / 14 |
| Release | 65 µs | 75 µs | 15 / 15 |

To reproduce, use the direct and function stores with a claim cap of 100
and one registered failure code. Capture their pgx statements and replay
them as prepared EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) calls with the same
parameters, rolling each transaction back. Alternate the order for 14
pairs per operation and discard the first two pairs. Compare execution
time only, excluding planning and network latency.

The claim binds a batch of one, owner and token as text and a 60-second
lease in bigint microseconds. The direct statement binds the batch as
bigint and the cap as integer. The function takes an integer batch and
fixes the cap at installation. Settlement uses text ID and token, with
bigint microseconds for extensions and retries and a text failure code
for retries and dead letters. Each transition matched one row. Updates
without RETURNING emit zero result rows; their function calls return one.

The outer Function Scan hides its inner access path. Nested plans from
auto_explain showed the claim index and fenced row lookups, not sequential
scans. Neither route needed physical reads in measured samples. The claim
paid the largest overhead (77 µs median) for the function call and its
separate execution context. Use the direct store when table access is
appropriate. Measure again with real backlog, overdue leases and competing
workers before sizing production.
