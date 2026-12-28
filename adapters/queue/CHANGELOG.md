# Changelog

All notable changes to this module are documented here.

## [Unreleased]

## [3.1.0] - 2026-12-28

### Added

- Use `Publisher.PublishJob` to send an existing worker payload with its
  original queue metadata and execution policy. The default `Publish` method
  still produces the same JSON task. No worker migration is required.

### Changed

- List every `reflect.Kind` and management classification explicitly in
  the publisher switches for the Golib lint floor. Behavior is unchanged.

## [3.0.1] - 2026-11-26

### Security

- Require `github.com/klauspost/compress` v1.20.2 (from v1.20.0; GO-2026-6865),
  `golang.org/x/crypto` v0.59.0 (from v0.57.0; GO-2026-5932),
  `golang.org/x/net` v0.62.0 (from v0.58.0; GO-2026-6603, GO-2026-6610,
  GO-2026-6611, GO-2026-6612, GO-2026-6617, GO-2026-6860 and GO-2026-6866) and
  OpenTelemetry v1.47.0 (from v1.45.0; GO-2026-6974). The vulnerable versions
  were reachable only from tests.

## [3.0.0] - 2026-10-22

### Changed

- Move to `github.com/faustbrian/go-transactional-outbox/adapters/queue/v3`
  and build on `github.com/faustbrian/go-queue/v2`. The `Queue` interface now
  takes go-queue v2 `core` and `job` types; envelope encoding, task identity
  and publish outcome classification are unchanged.

## [2.0.1] - 2026-10-09

### Changed

- Use Go 1.27.2 for development and CI with compiler-compatible source
  tooling, retaining the public Go 1.27.0 minimum. Rebuild applications
  with a patched toolchain to receive standard-library security fixes.
- Refresh dependency selections without changing the adapter public API,
  publication semantics, module identity, or Go 1.27.0 minimum.

## Unreleased

### Fixed

- Reject over-budget envelope payloads and metadata before copying them into
  a task snapshot; accepted encoded tasks retain independent byte ownership.

### Changed

- Clarify borrowed backend lifetime, encoding ownership, synchronous
  cancellation limits and acceptance-versus-retry disposition.
- Prepare the adapter as `/v2` for v2 outbox envelopes and relay types. Upgrade
  this adapter and the root together; Go 1.27 is required.
- Adopt checksum-verified `go-library-tools` v1.4.0 W14 enforcement and resolve
  the queue and outbox dependencies against their immutable public releases.

### Documentation

- Link directly to the immutable v1.4.0 persistence-and-durability family
  guidance.
- Publish schema-v2 cohesion metadata and versioned Golib ecosystem
  navigation for the queue adapter.
- Move detailed module guidance behind a concise README and documentation index.

## 1.0.0 - 2026-08-25

### Documentation

- Link the package README to package-owned documentation.

### Added

- Add a bounded, adapter-owned task payload with stable task, idempotency,
  ordering, content, event, schema, and metadata fields.
- Expose acceptance and retry disposition without collapsing unknown backend
  acceptance into a known rejection.
- Verify task round trips through durable Redis Streams and Valkey Streams
  producer paths.
- Prove unacknowledged redelivery, competing PostgreSQL relays, and actual
  subprocess-death windows before and after enqueue and delivery marking for
  both Redis Streams and Valkey Streams.

### Changed

- Publish the module from its standalone `github.com/faustbrian/go-transactional-outbox/adapters/queue` identity while preserving its documented API and behavior.
- Replace obsolete owned-module pseudo-version pins with the monorepo's local
  `v0.0.0` source-proxy coordinates; release tooling continues to emit exact
  `v1.0.0` dependency versions.
- Upgrade `golang.org/x/text` to v0.41.0 so the dependency graph no longer
  contains GO-2026-5970.
- Rename the unpublished module from `adapters/goqueue` to `adapters/queue`
  and its Go package to `outboxqueue` before v1.
- Publish the owned task payload instead of `Envelope.CanonicalJSON`, exclude
  relay attempt state from task identity, and attach only operational queue
  metadata without worker retry or scheduling policy.

### Migration

- Consumers must decode `Task` fields instead of the former canonical envelope
  and durably deduplicate `idempotency_key` or `task_id` before side effects.

### Fixed

- Replace unresolved owned-module `v0.0.0` requirements with immutable main
  pseudo-versions so workspace-disabled consumers resolve the adapter.

### Distribution

- Include the canonical MIT licence in the independently published module.

### Compatibility

- Added a pinned module export baseline so incompatible public API changes
  fail the canonical repository gate.

### Changed

- Require owned sibling modules at local `v0.0.0`; clean external consumers
  pin each module to an exact main pseudo-version.

- Refresh owned-module checksums against the final consolidated archives.
- Normalized standalone module metadata against the canonical owned dependency
  graph, including complete checksums for clean consumer resolution.
