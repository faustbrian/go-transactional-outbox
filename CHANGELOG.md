# Changelog

All notable changes to this project will be documented in this file. The
format follows Keep a Changelog, and releases follow Semantic Versioning.

Schema, envelope encoding, delivery semantics, exported errors, metrics, and
publisher contracts are public compatibility surfaces.

## Unreleased

## 2.6.0 - 2026-12-30

- Added `postgres.ClaimPartitionHeads` for application-owned event tables.
  A delayed, locked or exhausted head still blocks later work in its partition.
  Existing stores and migrations are unchanged.

- Added `relay.NewLeased` for sequential publication with application-owned
  records. A lost confirmation can stop the batch without scheduling a
  retry or discarding the record. Existing relay policies are unchanged.

- Added a separately versioned [RabbitMQ Queue adapter](adapters/rabbitqueue/README.md).
  The existing task queue and RabbitMQ Streams formats stay unchanged.

## 2.5.0 - 2026-12-28

### Added

- Use `relay.Relay.RunWithPolicy` to pause after a failed claim or a
  durably retried publication without building a separate polling loop.
  Existing `Run` calls still stop on errors and drain full batches immediately.

- PostgreSQL publishers can now claim and settle work with permission
  to execute six functions instead of direct access to the message table.
  Existing stores still use direct SQL. No functions are installed at startup.

## 2.4.0 - 2026-12-28

### Added

- Register fixed public labels in `postgres.StoreConfig.FailureCodes` to
  distinguish retry and dead-letter causes without storing publisher error
  text. Return a matching `postgres.FailureCode` directly. By default all
  non-nil causes are still redacted. No database migration is needed.

### Changed

- Use keyed `postgres.StoreConfig` literals when upgrading. Positional
  literals need the new field.

## 2.3.0 - 2026-12-28

### Added

- Set `postgres.StoreConfig.MaxClaimAttempts` to cap lease acquisitions even
  when a worker crashes before reporting the result. The next eligible claim
  dead-letters exhausted messages without publishing them again. Zero keeps
  the existing reclaim behavior. No database migration is needed.

### Changed

- Use keyed `postgres.StoreConfig` literals when upgrading. Existing positional
  literals need the new field. Configure every worker that claims from the
  same table before relying on the cap. A worker that already holds a lease
  may still publish.

## 2.2.0 - 2026-12-28

### Added

- Set `MaxRetryDelay` on both the relay and PostgreSQL store to allow
  custom retry delays up to one hour. The default limit and built-in jitter
  still cap retries at one minute. No database migration is needed.

### Changed

- Run CI with this repository's own `scripts/check.sh` and standard tools
  pinned in `tools/go.mod`: `go vet`, race-enabled tests, glippy, govulncheck,
  gosec, gitleaks and apidiff. Every module's integration tests run with the
  same PostgreSQL, Redis, Valkey and RabbitMQ Streams services as before,
  started by the repository's own `tools/testenv`. The repository no longer
  depends on go-library-tools; `.golib.yaml`, `modules.json`,
  `packages.json`, the golib Make targets, the cspell setup, the API text
  baselines and the `.verification` evidence are removed.

## 2.1.2 - 2026-12-05

### Changed

- List every relay transition explicitly in the relay switch for the Golib
  lint floor. Relay behavior is unchanged.

### Fixed

- The relay's default worker count is now `runtime.GOMAXPROCS(0)` instead of
  `runtime.NumCPU()`. It follows a container's CPU limit, so a pod limited to
  two CPUs on a large node no longer starts a publication worker for every CPU
  on the node.
  The default is capped at the 256-worker maximum, so a default above 256 is
  now capped where `New` used to reject the configuration.

## 2.1.1 - 2026-11-26

### Security

- Require `github.com/klauspost/compress` v1.20.2 (from v1.19.1; GO-2026-6865),
  `golang.org/x/crypto` v0.59.0 (from v0.55.0; GO-2026-5932, GO-2026-6354 and
  GO-2026-6355), `golang.org/x/net` v0.62.0 (from v0.57.0; GO-2026-6603,
  GO-2026-6610, GO-2026-6611, GO-2026-6612, GO-2026-6617, GO-2026-6860 and
  GO-2026-6866) and OpenTelemetry v1.47.0 (from v1.45.0; GO-2026-6974). The
  vulnerable versions were reachable only from tests.

### Changed

- Release the queue adapter as `adapters/queue/v3` on `go-queue/v2`.
- Release the Kafka adapter as `adapters/kafka/v3` on `go-kafka/v2`.

### Removed

- Remove the deprecated `adapters/gokafka` and `adapters/gorabbitstream`
  modules. Import `adapters/kafka/v3` and `adapters/rabbitstream/v2`; their
  last releases receive security fixes through the announced interval.

## 2.1.0 - 2026-10-22

### Changed

- Publish the current source and documentation with a fresh immutable tag.
- Build with Go 1.27.3 to address GO-2026-6809 in `crypto/x509`.
  Consumers should use Go 1.27.3 or newer.
- Publish independently versioned modules from the same source snapshot:
  - `adapters/gokafka/v2.1.0`.
  - `adapters/gorabbitstream/v2.1.0`.
  - `adapters/otel/v2.1.0`.
  - `adapters/queue/v2.1.0`.
  - `adapters/kafka/v2.1.0`.
  - `adapters/rabbitstream/v2.1.0`.

## [2.0.1] - 2026-10-09

### Changed

- Use Go 1.27.2 for development and CI with compiler-compatible source
  tooling, retaining the public Go 1.27.0 minimum. Rebuild applications
  with a patched toolchain to receive standard-library security fixes.
- Refresh dependency selections, including Testcontainers 0.44.0 for
  integration fixtures. The public API, envelope encoding, database schema,
  and delivery semantics are unchanged; Go 1.27.0 remains the minimum.
- Use the database clock in the PostgreSQL lease-expiry integration fixture
  so host clock skew cannot invalidate the test.
- Correct the adapter availability guide to reflect the published
  GoRabbitStream v2 facade.

## [Unreleased]

### Added

- Add `postgres.Writer.PrepareInsert` for bounded, validated SQL preparation
  without driver or transaction authority. Prepared statements own payload
  storage, return independent scalar arguments and explicitly type JSONB
  metadata for restricted transaction owners. Existing writer execution and
  database migrations are unchanged.

### Changed

- Clarify mutable envelope ownership, claim-attempt counts, lease fencing,
  ambiguous database outcomes and cooperative per-cycle relay lifecycle.
- Prepare the root as `/v2` with Go 1.27 as its minimum toolchain. Envelope
  encoding and database migrations remain unchanged. Existing v1 adapters
  continue using their published v1 root until separately migrated.
- Clarify latest-published-major security support and the shared vulnerability
  response policy without prematurely ending v1 support.
- Select OpenTelemetry SDK 1.45.0 for the Testcontainers test dependency graph;
  the root production packages remain independent of the SDK.
- Require Go 1.27.0 across every module, development, CI, and compatibility
  surface.
- Move RabbitMQ Streams integration coverage to the target-oriented transport
  adapter.
- Make the deprecated RabbitMQ Streams adapter a compatibility facade over
  its target-oriented successor.

- Publish complete schema-v2 cohesion metadata and versioned Golib ecosystem
  navigation for the outbox module and its six independently releasable
  adapters.
- Adopt the checksum-verified `go-library-tools` v1.4.0 CLI, add the local
  `make cohesion` validation entry point, and pin reusable-workflow W14
  enforcement to its immutable revision.
- Give the PostgreSQL identifier and Kafka adapter fuzz gates enough time for
  cold-cache builds and managed service setup.

- Replace the repository-local verification implementation and service
  fixtures with the pinned `go-library-tools` v1.0.4 CLI and reusable workflow
  while preserving module policy and content-addressed evidence.
- Use canonical public module checksums for nested adapters instead of
  bootstrap-only archives.

### Documentation

- Document the versioned security threat model and affected published versions
  for expired lease transitions and publisher admission before copying.
- Add target-oriented Kafka and RabbitMQ Streams adapter entry points and a
  migration guide for the retained deprecated module paths.
- Link the outbox README directly to the immutable v1.4.0
  persistence-and-durability family guidance.
- Align maintained documentation with the stable v1 release contract and
  remove obsolete candidate or verdict wording.

- Replace archived monorepo links and completed execution artifacts with a
  standalone, human-oriented documentation structure.

### Fixed

- Reject expired lease transitions after acquiring PostgreSQL row ownership,
  including leases that expire while an update waits for another transaction.
- Preserve all application metadata when transport metadata is present during
  RabbitMQ Streams publication.

## [1.0.0] - 2026-08-25

### Changed

- Upgrade archive and cryptography dependencies across the root, queue, and
  Kafka adapter modules to current security-fixed releases.

- Exclude intentional nested modules from root local-proxy archives so local,
  bootstrap, CI, and public module checksums describe the same source
  boundary.

- Track the pinned documentation-tool lockfile so clean CI checkouts install
  the exact validated cspell dependency.

- Reconcile standalone dependency checksums against deterministic current
  module archives so CI, local verification, and release consumers resolve
  identical content.

- Harden standalone documentation validation with deterministic spelling and
  link checks, package-specific documentation gates, and repository-local
  contributor guidance.

### Documentation

- Correct stale package, standalone, and authoritative-source links in public
  documentation.

### Documentation

- Replace obsolete standalone-repository links and workflow claims with
  monorepo-canonical targets and current release guidance.

- Link the package README to package-owned documentation.

### Fixed

- Upgrade `golang.org/x/text` to v0.41.0 so the dependency graph no longer
  contains GO-2026-5970.
- Pin standalone publisher adapters to resolvable immutable main revisions so
  their workspace-disabled module and release gates can run independently.

### Compatibility

- Rename the unpublished OpenTelemetry adapter module to `adapters/otel`.
- Added a pinned module export baseline so incompatible public API changes
  fail the canonical repository gate.

### Added

- Bounded deterministic envelope construction.
- Caller-owned pgx transactional writer and atomic batch insertion.
- PostgreSQL schema, claims, leases, retries, dead letters, replay audit, and
  delivered-record pruning.
- Bounded cancellation-aware relay with scoped ordering and error
  classification.
- Payload-safe publisher panic containment through normal retry policy.
- Automatic in-flight lease renewal with cancellation on ownership uncertainty.
- Separately versioned `queue` publisher adapter.
- Payload-safe lifecycle events, structured logging, readiness checks, and
  PostgreSQL backlog diagnostics.
- Archive-before-delete retention with idempotent archive guidance.
- Bounded payload-free administrative inspection and replay/retention events.
- Bounded dead-letter pruning and archive-before-delete retention.
- Separately versioned `telemetry` metrics and trace-linkage adapter.
- Low-cardinality backlog depth and oldest-pending-age gauges.
- PostgreSQL 14-18 CI matrix, safety checks, fuzz targets, allocation
  benchmarks, and meaningful 100% production coverage gates.
- Goroutine-leak detection, real migration rollback, and hot-set/retention
  query-plan assertions.
- Real PostgreSQL duplicate-window fault injection after publisher acceptance.
- Real PostgreSQL graceful-cancellation lease-release evidence.
- Compiled duplicate-consumer and queue relay examples.
- Exact `idempotency` consumer integration and atomic completion guidance.
- Real PostgreSQL canceled-context atomicity matrix for every store transition.
- Workspace-disabled publisher adapter integration matrix in CI.
- Writer-side envelope and batch validation that prevents direct construction
  from bypassing resource or new-record bounds.
- Infallible canonical timestamp encoding with insert-time JSON range checks.
- Observer and structured-logger panic containment at diagnostic boundaries.
- Conduct, support, contribution, and custom-schema migration policies.
- Go 1.26.5 minimum to exclude GO-2026-5856 from release toolchains.
- Canonical `migrations` source format and cross-repository compatibility
  tests.
- PostgreSQL writer failure, timeout, read-only, fairness, policy-callback,
  persistence-ceiling, and archive-panic hardening evidence.
- Default-deny replay authorization with a panic-contained, payload-safe
  `ReplayAuthorizer` hook.
- Real PostgreSQL serialization-failure, deadlock, retention-cutoff,
  long-snapshot, VACUUM, database-restart, and concurrent operator evidence.
- Real four-process claim contention and ambiguous publisher-timeout duplicate
  evidence.
- Actual post-claim process-death, lease-reclaim, and stale-token evidence.
- Empty, normal, and 40,100-row claim/delivered/dead query-plan evidence.
- Dedicated publisher-failure fuzzing and real PostgreSQL claim benchmarks at
  empty, 1,000-row, and 100,000-row backlogs.
- Reproducible recovery and sibling `migrations` integration gates.
- Relay option fuzzing across every configured numeric bound and timer.
- Explicit schema-upgrade, concurrency, and rollback-policy matrix.
- Unreleased security-support policy and explicit callback liveness boundary.

### Changed

- Publish the module from its standalone `github.com/faustbrian/go-transactional-outbox` identity while preserving its documented API and behavior.
- OpenTelemetry guidance now documents the adapter's fixed privacy-safe
  dimensions and bounded, application-owned exporter shutdown contract.
- Readiness now requires a writable PostgreSQL primary.
- Persisted publisher failure diagnostics are bounded and payload-safe.
- Relay heartbeat, classifier, and backoff callbacks are panic-contained and
  bounded.
- The initial schema aligns the full payload-version range and enforces
  string-map metadata, payload, identity, replay, lease, and diagnostic
  ceilings.
- Store and relay batches, workers, attempts, and lease durations now have
  absolute ceilings; oversized custom Store responses fail before relay-owned
  job-buffer allocation.
- Retry persistence now accepts a bounded duration and schedules from the
  PostgreSQL clock, so relay host skew cannot extend the one-minute bound.
- Replay and archive rollback cleanup now uses a detached five-second deadline
  so canceled callers or network partitions cannot leave cleanup unbounded.
- Attempts are constrained and claim-saturated at the relay's absolute 10,000
  ceiling so direct SQL cannot create an overflow-based poison row.
- Message and replay-audit timestamps must be finite so PostgreSQL infinity
  values cannot create rows that pgx cannot decode.
- Persistent timestamps are restricted to envelope years 0000–9999 so direct
  SQL cannot create non-RFC3339 canonical payloads.
- Replay schedules outside years 0000–9999 fail before authorization or SQL.
- Relay and store diagnostic clock panics degrade to zero-time metrics without
  interrupting durable operations.

[Unreleased]: https://github.com/faustbrian/go-transactional-outbox/compare/v2.1.1...HEAD
[1.0.0]: https://github.com/faustbrian/go-transactional-outbox/releases/tag/v1.0.0
