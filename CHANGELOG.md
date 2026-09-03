# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.5.0] - Unreleased

### Added
- Binary-mode `ce-*` context/extension header values are now canonicalized per
  the CloudEvents HTTP Protocol Binding (RFC 7230 quoted-string unescaping then
  a single percent-decode); malformed encodings are rejected with `400`, and
  deduplication keys use the decoded `source`/`id` (CEB-048).
- `middleware.ReserveOutcome` (`ReserveAcquired`/`ReserveDuplicate`/
  `ReserveInFlight`/`ReserveAtCapacity`).
- `JobToCloudEvent` projections for complete, chronologically valid
  `job.completed` and `job.cancelled` jobs, with exact schema data and no
  invented cancellation metadata (CEB-051).
- Binary-mode support for core `ce-dataschema`, decoded and applied through
  CloudEvents `SetDataSchema`.
- `http.ResponseController` support through recorder `Unwrap`, including
  conditional `FlushError` forwarding.

### Changed
- **Breaking:** `middleware.Deduplicator.Reserve` now returns
  `middleware.ReserveOutcome` instead of `bool`.
- **Breaking:** `ReserveOutcome` now distinguishes committed duplicates
  (`ReserveDuplicate`) from active reservations (`ReserveInFlight`); custom
  stores must return the correct outcome.
- Active reservations are retryable, not processed: a single in-flight event
  receives JSON `503` with `Retry-After`, while batches record `in_flight`
  failures and return retryable `503` when no entry can proceed.
- The bounded `MemoryDeduplicator` never evicts an unexpired committed key;
  at capacity it refuses new reservations and the middleware responds with a
  bounded `503 Service Unavailable` instead of enqueueing without idempotency
  protection (CEB-046).
- The process-local memory-store defaults are now a 5-minute transport retry
  window and 100,000 entries. Longer retention or high-volume delivery should
  use an injected external store.
- `MemoryDeduplicator` now stores only fixed 32-byte SHA-256 digests of a
  length-delimited decoded `(source, id)` encoding, so attacker-controlled
  source and ID strings are never retained in its maps/list while injected
  `Deduplicator` implementations continue receiving the semantic key
  unchanged (CEB-053).
- A CE-012 reservation now commits when a final 2xx status is observed before a
  response `Flush`, and when a non-passthrough handler returns normally without
  writing an explicit response (the `net/http` implicit `200 OK`). Bare
  `Flush`, panic, non-2xx, and 101 Switching Protocols / hijack protocol
  takeover outcomes release (CEB-047, CEB-052).
- An empty structured batch is now a `204 No Content` no-op (was `400`), and a
  non-empty batch mixing `specversion` values is rejected with a bounded `400`
  (CEB-049).
- Converted structured, binary, and batch requests now remove all consumed
  `ce-*` headers/trailers and stale CloudEvents representation metadata before
  forwarding, preventing nested interceptors from double-converting or
  duplicate-dropping the enqueue while preserving auth/correlation headers
  (CEB-050).
- Binary `ce-datacontenttype` is rejected; binary `datacontenttype` comes
  solely from HTTP `Content-Type`.
- CloudEvents batch bodies must be top-level JSON arrays; `null` is rejected
  while `[]` remains a `204` no-op.
- Resolved inbound job types now enforce the OJS 255-byte lowercase
  dot-segment grammar after both mapping and prefix stripping.
- `WithEventID` rejects leading/trailing whitespace so its authoritative value
  cannot be silently normalized by CloudEvents `SetID`.
- `job.enqueued` projection and available-job response transformation now
  require authoritative `enqueued_at`; they never fall back to `created_at`.
- Cancelled projections no longer source `reason` or `cancelled_by` from
  client-writable `Job.Meta`.

## [0.4.0] - 2026-04-20

### Added
- Project governance files (`CONTRIBUTING.md`, `CODE_OF_CONDUCT.md`, `SECURITY.md`).

## [1.0.0-rc.1] - 2026-02-14

### Added
- Initial CloudEvents bridge release candidate with bidirectional CloudEvents ↔ OJS job mapping and middleware support.
