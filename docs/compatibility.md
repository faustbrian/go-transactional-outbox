# Compatibility Policy

[Documentation map](index.md) · [Repository README](../README.md)
[Next: Quickstart](quickstart.md)

SemVer applies independently to core and every adapter module. Compatibility
surfaces include canonical encoding, migrations, delivery semantics, errors,
metrics, observer events, and publisher behavior.

Root v2 requires Go 1.27.0 and uses the `/v2` module path. The adapter versions
below remain the published v1 cohort, whose public signatures require v1 root
types; they are not root v2 compatibility evidence. See the
[major-version migration boundary](adapter-migration.md#root-v2-migration).

Development and CI use Go 1.27.2. The Go 1.27.0 public minimum describes
compiler compatibility, not a security recommendation. Rebuild applications
with a patched toolchain to receive standard-library security fixes.

| Surface | Versions | Evidence and boundary |
|---|---|---|
| Go | 1.27.0 minimum and stable | Linux, macOS, and Windows unit jobs |
| PostgreSQL | 14, 15, 16, 17, 18 | Full migration, crash, isolation, multi-process, retention, and plan integration per major |
| pgx | v5.10.0 | Caller transaction, pool, errors, cancellation, and connection loss |
| Kafka | `adapters/kafka` v1 | First-party producer contract, confirmed synchronous publication, bounded mapping, and error categories |
| RabbitMQ Queues | `adapters/rabbitqueue` v1 with `go-rabbitmq-queues` v1.1.2 | Native synchronous publisher confirms, persistent mandatory routing and stable application message IDs. No topology or lease ownership |
| RabbitMQ Streams | `adapters/rabbitstream` v1 with `go-rabbitmq-streams` v1.1 | First-party producer contract, broker confirmation, bounded mapping, error categories, and the target-oriented RabbitMQ transport adapter |
| queue | adapter-pinned v1 | Standalone adapter race, coverage, fuzz, acceptance, error, and cancellation tests |
| telemetry | adapter-pinned v1 | Runtime standard providers and propagator |

## Publisher matrix

| Publisher | Acceptance result | Context behavior | Retry interaction |
|---|---|---|---|
| Application implementation | `Publish` returns `nil` | Must honor cancellation according to its transport contract | Outbox classifies returned errors and caps retries at one minute unless both limits explicitly allow more |
| `outboxkafka.Publisher` | synchronous producer returns `nil` after broker acknowledgement | Passes the relay context through; cancellation after admission can be ambiguous | Adds no retry; `ClassifyError` keeps ambiguous and recoverable outcomes transient |
| `outboxrabbitqueue.Publisher` | valid `PublishConfirmed` with no error or return | Cancellation before sending is not sent. Cancellation after sending can leave acceptance ambiguous | Invalid records and mandatory returns are permanent. Other failures are transient. Ambiguity needs reconciliation before automatic retry when duplicates are not safe |
| `outboxrabbitstream.Publisher` | first-party client returns `DeliveryConfirmed` | Passes the relay context through; interruption can leave confirmation unknown | Adds no retry; definite invalid input/rejection is permanent and ambiguity is transient |
| `outboxqueue.Publisher` | synchronous `Queue` returns `nil` | Rejects an already-canceled context; pinned `queue` has no context parameter, so an in-flight call cannot be interrupted | A queue error uses outbox retry policy; retries performed by a job worker after queue acceptance are downstream and do not cause outbox republish |
| `outboxotel` wrapper | delegates the wrapped publisher result unchanged | Extracts context and passes the relay context through | Adds no retry; generic span failure status does not classify the error |

A malformed publisher response is structurally impossible: `Publisher`
returns only `error`. `nil` means accepted and every non-nil value enters the
bounded failure policy; no partial-success fields are interpreted.

For `outboxqueue.Publisher`, cancellation after the synchronous queue call starts
does not change a successful acceptance into an error. Doing so would cause the
outbox to retry an envelope already accepted by `queue`. The call can delay
relay shutdown until the upstream producer returns, so deployments must bound
the configured worker implementation's own network and request timeouts.
The relay's maximum attempts bound counts only outbox publication attempts.
Adapters add no retry loop. Broker, job-worker, transport, and consumer retries
are separate downstream budgets and can multiply total processing attempts, so
operators must cap and monitor them independently.

Claims require a writable primary; cloud proxies and pooler modes need their
own validation and must refresh a changed endpoint after failover. The live
restart exercise proves readiness failure during outage and recovery of a
pre-outage pending record after route refresh; it does not certify a cloud
provider's promotion or DNS behavior. Before publishing adapters, replace
repository-local core `replace` directives with a released compatible core
version.

Publisher errors and error classes are fuzzed independently from option
validation. A publisher timeout after possible acceptance is tested against
real PostgreSQL and produces the expected bounded duplicate on retry.
