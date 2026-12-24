# Changelog

## Unreleased

- Implement `PersistCredentialCompromise`, so the kernel credential-compromise
  path can run in production. It persists `password.compromised.v1` or
  `passkey.compromised.v1` with the user and credential-authority successors
  in the `identity-credential-compromise-v1` payload, beside the retained
  lifecycle binding, as credential replacement does.

- Export `CanonicalLifecycleIndexSQL`, the writer's own structural proof of
  the retained canonical event-ID index, so native owners can gate readiness
  on the same check. No behaviour changes.

- Persist the closed risk replay-completion metadata on the native owner's
  borrowed closure transaction, with the original canonical event identity
  and the existing immutable binding and pruning rules. Generic Work still
  rejects the arm; no migration is added.

- Persist the exact selected email-OTP password-reset lifecycle through the
  existing credential-reset effect writer. Retain its distinct operation and
  independent successors; ordinary/phone payloads, validation and migrations
  remain unchanged.

- Persist the exact selected canonical risk-policy-change envelope through the
  original lifecycle writer and retained event binding. Reject missing typed
  envelopes and mismatched native scope without legacy fallback; existing
  lifecycle arms, SQL and migrations are unchanged.

- Persist the explicitly selected guarded canonical family-revocation envelope
  through the original lifecycle writer and retained event binding. Preserve
  default scalar and single-session publication, SQL and migrations.

- Persist explicitly selected canonical single-session revocation envelopes
  through the existing lifecycle writer and retained event binding. Preserve
  scalar publication, original transport identity and existing lifecycle arms.

- Persist the closed risk epoch-unavailable metadata on the native owner's
  borrowed transaction. Retain the original canonical revision, occurrence and
  event identity using the existing immutable binding and pruning rules, without
  adding a migration or changing publication and generic Work behavior.

- Persist exact HIBP configuration-change events through original Work and the
  existing canonical writer, preserving causal identity, closed scope and
  retained uniqueness without a legacy fallback or provider payload.

- Persist exact canonical HIBP cache-reset events through existing Work, binding
  actual predecessor and opaque configuration scope without legacy fallback.
  Preserve current creation/site/configuration and dedicated risk writers,
  retained uniqueness, SQL and migrations.

- Persist the opt-in canonical CAPTCHA provider-secret-rotation envelope in the
  original Work, with exact typed predecessor/site identity and no legacy
  fallback. Existing retained uniqueness, writer SQL and migrations are unchanged.

- Persist the opt-in canonical CAPTCHA configuration-change envelope in the
  original native Work. Bind its typed predecessor exactly, deny legacy
  fallback, and preserve the site/risk/admin/creation arms and existing
  retained uniqueness, SQL and migrations.

- Add the dedicated canonical risk epoch-publication consumer on the native
  owner's borrowed transaction. Report actual insertion versus proven retained
  duplicate using the existing immutable binding and pruning authority; preserve
  creation/site Work arms, password replacement and migration/SQL bytes.

- Persist the opt-in typed canonical CAPTCHA site-disabled envelope through
  the existing lifecycle contributor and original transaction. Preserve the
  distinct transport/event IDs and retained uniqueness, reject missing typed
  payloads without legacy fallback, and leave creation and migrations unchanged.

- Persist the exact administrative password-set operation through the existing
  credential-successor envelope and original password-changed event authority.
  Self-change/reset payloads and migration bytes remain unchanged.

- Persist the opt-in canonical identity-created CBOR envelope through the
  existing lifecycle phase. Opt in to a fixed migration history with bounded
  metadata DDL and a separate concurrent retained-uniqueness index. Reject
  missing/invalid uniqueness before canonical writes. The legacy transactional
  bootstrap, payloads and IDs are unchanged.

- Persist verified-phone and distinct account-creation lifecycle events through
  the original signup transaction. Require native staging before either write
  and preserve immutable command/index/digest bindings; no migration is added.

- Restore native phone password-reset lifecycle persistence. Keep its original
  operation and separate credential, user and authority versions without
  changing the existing email reset format or migrations.

- Persist paired invitation/membership and OAuth grant/consent lifecycle events
  through the original protected transaction. Preserve both event indices and
  immutable replay bindings alongside the existing passkey/account/session
  phases; unstaged secondary events fail closed. No migration is added.

- Persist an explicitly staged original passkey-signup session lifecycle with
  account and credential creation in the same transaction. The distinct typed
  phase requires session staging and retains immutable event bindings; the
  existing two-event phase and migration bytes remain unchanged. Adopt the
  matching public kernel session-staging contract before composition.

- Persist canonical passkey-credential and distinct account-creation lifecycle
  events in the original signup transaction using retained command/index/digest
  bindings. Adopt the public kernel passkey-registration contract and current
  outbox-v2 writer; existing APIs, payloads and migration bytes remain unchanged.
  The native owner still supplies actual verification, MFA and session effects.

- Preserve pending identifier-removal cascade ID and generation in the
  transactional lifecycle payload. Non-cascade payload bytes and replay
  bindings remain unchanged; publication does not acknowledge consumer cleanup.

- Restore this independent adapter against current identity and outbox-v2
  engines. Use its unversioned repository-relative module path, not a `/v2`
  segment before `postgres/identity`; module tags are independent. Existing
  lifecycle payloads, retained bindings and migration bytes are unchanged.

- Persist both login and passwordless account-creation lifecycle events through
  the original consuming transaction. Reuse immutable command/index bindings;
  an event failure rolls back with account creation, session and one-time use.

- Persist native password-reset lifecycle events with exact independent user,
  credential and credential-authority successors through the original Work.
  Keep reset and change operation/event bindings distinct while preserving
  existing replacement payloads, outbox bindings and schema. This does not
  authorize recovery or acknowledge another owner's session cleanup.

- Persist native password-change lifecycle events with separate user and
  credential-authority version successors in the original transaction. The
  distinct credential-replacement payload retains exact decimal versions and
  existing immutable outbox bindings; no schema or generic payload change is
  required. Adopt the current identity replacement contract before composition.

- Adopt the primary identifier/verification storage migration. Existing
  creation, profile and administrative composition retains atomic audit/outbox
  behavior and original receipts with the expanded identity schema. Generic
  outbox contracts and migrations remain unchanged.

- Adopt the administrative typed-field identity adapter. Public administrative
  updates compose with production audit/outbox participants, retaining protected
  audit classification, original receipts and current redaction. Actual outbox
  write failures roll back domain and successful-audit prefixes; expired
  unexecuted reservations need all frozen participants' negative evidence.
  Generic outbox contracts and migrations remain unchanged.

- Adopt the durable profile identity adapter and canonical audit-alias recovery
  correction. Public profile updates compose with real PostgreSQL audit/outbox
  participants, preserving original receipts, current redaction, partial typed
  field updates and atomic rollback. Expired unexecuted commands reconcile only
  from the frozen participants' negative evidence. Generic outbox APIs and
  storage profiles remain unchanged.

- Exercise public user creation, exact replay, denial and abandoned-command
  recovery with the real identity, audit and outbox PostgreSQL adapters.
  The optional integration module pins the audit PostgreSQL contributor;
  generic outbox consumers gain no identity or audit dependency.

- Add invocation-bound read-only RecoveryContributor evidence over retained
  tenant/command/index bindings. Pruning and relay scheduling do not erase
  participant effects; extra or wrong-index bindings remain unknown. No new
  migration or write privilege is needed. Positive evidence is not a receipt.

- Add an optional outbox-owned identity lifecycle contributor using the sole
  Coordinator's generation-bound Work and existing outbox payload schema.
- Persist immutable command/index/envelope-digest bindings so exact replay
  cannot recreate pruned notifications; reject conflicting bindings and bytes.
- Supply additive, forward-only binding migrations in a separate ledger
  namespace. Existing generic outbox messages and released v1 adapters remain
  unchanged. Requires Go 1.27 and the pinned unpublished development contracts.

### Security

- Require `github.com/klauspost/compress` v1.20.2 (from v1.19.1; GO-2026-6865),
  `golang.org/x/crypto` v0.59.0 (from v0.57.0; GO-2026-5932) and
  `golang.org/x/net` v0.62.0 (from v0.58.0; GO-2026-6603, GO-2026-6610,
  GO-2026-6611, GO-2026-6612, GO-2026-6617, GO-2026-6860 and GO-2026-6866). The
  vulnerable `github.com/klauspost/compress` and `golang.org/x/net` versions
  were reachable only from tests. Production packages import
  `golang.org/x/crypto`, but govulncheck found no imported vulnerable package.
