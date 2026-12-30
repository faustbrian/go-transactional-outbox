# Contributing

## Before Editing

1. Read [`AGENTS.md`](AGENTS.md) and the affected module's current docs.
2. Run the focused tests for the affected module.
3. Identify dependants among this repository's modules (`.`, `adapters/kafka`,
   `adapters/otel`, `adapters/queue`, `adapters/rabbitqueue`, `adapters/rabbitstream`,
   `postgres/identity`).
4. Preserve unrelated work and generated/corpus provenance.

## Changes

Keep commits focused and conventional. Update every affected changelog with
the behavior and migration impact. Public API changes require compatibility
evidence and documentation. Specification behavior requires a decision record,
fixture coverage, and interoperability evidence.

New direct dependencies and dependency updates must follow the
[dependency governance policy](AGENTS.md#dependencies-and-supply-chain). Package-local
update bots are forbidden; the root policy owns every module and action update.

Specification-backed changes must follow the
[specification governance contract](AGENTS.md#design), update
the affected stable decision entries, and complete the Specification Decisions
section of the pull request template. An unresolved interpretation or stale
source pin is release-blocking; peer behavior cannot silently select policy.

Required release mutation gates must finish with zero surviving viable mutants.

Do not add package-local workflows, permanent replacements, machine-specific
paths, bypass flags, broad mutation exclusions, or aggregate quality metrics
that hide a failing package.

## Verification

Use Go 1.27.2 for verification; public module minima remain Go 1.27.0.
An isolated checkout needs no sibling repositories or coordination goal files.
Begin with deterministic root tests and one active target when its envelope
boundary changes, using a disposable cache for each bounded session:

```bash
(
  set -eu
  GOCACHE="$(mktemp -d)"
  export GOCACHE
  trap 'rm -rf "${GOCACHE}"' EXIT
  GOWORK=off go test ./...
  GOWORK=off go test . -run '^$' -fuzz '^FuzzEnvelopeBuilder$' -fuzztime=2s -timeout=2m
)
```

The deterministic command executes fuzz seeds/corpus, not active fuzzing.
It excludes intentional nested modules and the `integration` tag; it is not
database or broker qualification.

`scripts/check.sh` runs the same checks as CI: `go vet`, `go test -race`, the
glippy lint configured in `.glippy.toml`, govulncheck and gosec, for every
module. Tool versions are pinned in `tools/go.mod`, so the Go toolchain is the
only prerequisite. Run one step with `scripts/check.sh test` (or `vet`, `lint`,
`vuln`, `gosec`). `API_BASE=<commit> scripts/check.sh api` fails on
incompatible API changes since that commit; CI runs it against the pull
request's base. CI also runs `scripts/check-docs.sh --local`, which keeps the
required documentation present and refuses false exactly-once claims, and a
short fuzz smoke for each registered fuzz target.

CI runs each module's `integration` tests on their own module pins. They need
Docker: PostgreSQL and Kafka tests start ephemeral Testcontainers instances,
and `tools/testenv` starts the PostgreSQL, Redis, Valkey, RabbitMQ Queues and RabbitMQ Streams
services the modules declare, runs the tests with their connection settings
and removes them again. For example:

```bash
cd tools && GOWORK=off go run ./testenv -services=redis,valkey -- \
  bash -c 'cd ../adapters/queue && GOWORK=off go test -tags=integration -count=1 -timeout=20m ./...'
```

The root module and `postgres/identity` use `-services=postgresql`,
`adapters/rabbitqueue` uses `-services=rabbitqueue`,
`adapters/rabbitstream` uses `-services=rabbitstream-standalone`, and
`adapters/kafka` runs without `tools/testenv`. None of them uses an existing
application or production database.

The relay race in the normal tests proves lease-renewal failure cancels
publication without committing a delivery/retry/dead/release transition, while
cancellation releases the owned claim. These fake-store assertions do not
qualify live SQL locking or broker acknowledgements.

glippy accepts the existing findings recorded in each module's
`.glippy-baseline.json`; new findings fail. Fix a finding, or suppress it
inline with `//glippy:ignore <rule> <reason>`. Secret scanning runs gitleaks
with `.gitleaks.toml`; reviewed false positives go in `.gitleaksignore` as
exact finding fingerprints.

Select the explicit full checks when their risk applies:

```bash
./scripts/check-docs.sh
make recovery POSTGRES_VERSION=18
make migration-integration POSTGRES_VERSION=18
```

Recovery uses owned ephemeral fixtures; migration interoperability is an
explicit source-composition check using `GO_MIGRATIONS_DIR` (default
`../go-migrations`), not an ordinary standalone prerequisite. Report
unavailable or failing commands.

## Adding A Module

Follow [repository structure policy](AGENTS.md#repository-structure). New modules
require an explicit purpose, ownership boundary, dependency review, full
quality gates, documentation, changelog, license, security policy and
compatibility plan.

