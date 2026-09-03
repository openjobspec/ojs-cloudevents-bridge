# ojs-cloudevents-bridge
[![Stability: beta](https://img.shields.io/badge/stability-beta-yellow.svg)](https://github.com/openjobspec/openjobspec/blob/main/STABILITY.md)

Bidirectional CloudEvents ↔ OJS mapping bridge for [Open Job Spec](https://github.com/openjobspec).

Implements the mapping rules defined in the [OJS CloudEvents Interoperability spec](../spec/spec/ojs-cloudevents-interop.md).

## Installation

```bash
go get github.com/openjobspec/ojs-cloudevents-bridge@v0.5.0
```

## Packages

| Package | Description |
|---------|-------------|
| `bridge` | Core mapping functions: OJS jobs/events ↔ CloudEvents |
| `middleware` | HTTP middleware for intercepting CloudEvents at OJS endpoints |

## Usage

### Convert OJS Event → CloudEvent

```go
import "github.com/openjobspec/ojs-cloudevents-bridge/bridge"

ce, err := bridge.EventToCloudEvent(ojsEvent,
    bridge.WithSource("ojs://my-service/prod"),
    bridge.WithEventID(authoritativeOccurrenceID),
)
// ce is a CloudEvents v1.0 event ready to publish
```

`ojs.Event` does not currently expose an event/occurrence ID. The bridge
therefore requires the producer's authoritative ID and refuses to invent a
CloudEvents `id` from event content. `evt.Type` and `evt.Time` must also be
non-empty/non-zero: both are silently acceptable to the CloudEvents wire
format (an empty type would just collapse into the bare configured prefix,
and `time` is CloudEvents-optional), so `EventToCloudEvent` checks them
explicitly instead of relying on `Validate()` to catch an incomplete
upstream event.
`WithEventID` is preserved exactly: empty values and values with leading or
trailing whitespace are rejected rather than silently accepting the
normalization performed by the CloudEvents setter.

`evt.Source` is required too, directly or via a non-empty `WithSource`:
`EventToCloudEvent` preserves a non-empty `evt.Source` by default, and an
explicit `WithSource` always overrides it, but an empty override is rejected
and if neither source is present the call returns a clear error rather than
emitting a self-declared placeholder source. The `DefaultSource` constant is
retained only so existing references to it still compile; the bridge no
longer emits it implicitly.

### Convert OJS Job → CloudEvent

```go
ce, err := bridge.JobToCloudEvent(job,
    bridge.WithSource("ojs://my-service/prod"),
    bridge.WithEventID(authoritativeOccurrenceID),
)
```

The job ID remains the CloudEvents `subject`; it is not reused as the
occurrence `id`. Unlike `EventToCloudEvent`, `JobToCloudEvent` always
requires a non-empty explicit `WithSource`: `ojs.Job` has no `source` field
of its own for the bridge to preserve, so there is nothing to fall back to.

Only lifecycle occurrences fully supported by authoritative fields in the
job envelope are emitted: `job.enqueued`, `job.scheduled`, `job.completed`,
`job.cancelled`, and `job.discarded`. Completed projection requires
`created_at`, `started_at`, `completed_at`, and a positive attempt, derives
nonnegative `duration_ms`, and includes `result` only when present.
`job.enqueued` requires authoritative `enqueued_at` (never a `created_at`
fallback); scheduled chronology remains checked when `scheduled_at` exists.
Cancelled projection requires `created_at` and `cancelled_at` and emits no
optional cancellation actor/reason fields: `Job.Meta` is client-writable and
cannot authoritatively supply them. Invalid chronology or any missing required
fact returns an error rather than inventing event data.

### Convert a filtered OJS Event batch

```go
events, err := bridge.FilterEvents(ojsEvents,
    bridge.WithAllowedTypes("job.completed", "job.failed"),
    bridge.WithEventIDResolver(func(event ojs.Event) (string, error) {
        return occurrenceStore.IDFor(event)
    }),
)
```

The resolver is invoked once per selected event in input order. Resolver
errors are returned with the original event index/type, together with the
successfully converted prefix.

### Convert CloudEvent → OJS Enqueue Request

```go
// Default trigger namespace
req, err := bridge.CloudEventToJob(triggerEvent)
// org.openjobspec.trigger.email.send -> email.send

// Custom trigger namespace
req, err = bridge.CloudEventToJob(customTriggerEvent,
    bridge.WithTriggerTypePrefix("com.acme.trigger."),
)

// With explicit type mapping
req, err := bridge.CloudEventToJob(cloudEvent,
    bridge.WithTypeMap(map[string]string{
        "com.stripe.charge.succeeded": "billing.process_charge",
    }),
)
// req.Type == "billing.process_charge"
// req.Meta contains trigger traceability fields
```

Inbound prefix stripping is intentionally limited to
`org.openjobspec.trigger.` by default. Outbound lifecycle types such as
`org.openjobspec.job.completed` are rejected to prevent feedback loops unless
the caller explicitly maps them with `WithTypeMap`. `WithTypePrefix` configures
outbound event types only; use `WithTriggerTypePrefix` for custom inbound
trigger namespaces.
After mapping or prefix stripping, the resolved job type must satisfy the
local OJS constraint: at most 255 bytes and
`^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$`.

### HTTP Middleware

Intercept incoming CloudEvents and convert them to OJS enqueue requests. Three
request shapes are recognized, independent of one another:

- Structured mode: `Content-Type: application/cloudevents+json`, a single
  CloudEvent JSON body.
- Batch mode: `Content-Type: application/cloudevents-batch+json`, a JSON
  array of CloudEvents (spec § 10). Only an array is valid: `null` and other
  top-level JSON values are rejected with JSON `400`. An empty array is a
  `204 No Content` no-op with no downstream call, and every event in a
  non-empty batch must share one `specversion` -- a mixed-version batch is
  rejected with a JSON `400`.
- Binary mode (CE-015, spec § 9.3): `ce-specversion`/`ce-id`/`ce-type`/
  `ce-source` headers, independent of `Content-Type`. The request body
  becomes the CloudEvent `data`; optional `ce-subject`, `ce-time`, and
  `ce-dataschema` map to core attributes, while standard HTTP `Content-Type`
  supplies `datacontenttype`. `ce-datacontenttype` is rejected in binary mode
  rather than overriding `Content-Type`; other `ce-*` headers become extension
  attributes. All `ce-*` context and extension header values are decoded
  exactly once per the CloudEvents HTTP Protocol Binding (RFC 7230
  quoted-string unescaping followed by a single percent-decode); a malformed
  quoted-string or percent sequence is rejected with a `400`, and the
  deduplication key is derived from the decoded `source`/`id`.

After any successful single or batch conversion, the middleware removes all
consumed `ce-*` context/extension headers and trailers (including stray
binary-mode headers on a structured request), replaces CloudEvents content
metadata with the OJS JSON representation metadata, and preserves unrelated
authentication and correlation headers. This makes nested interceptor stacks
safe: an inner interceptor sees the converted OJS request rather than
detecting and converting the same CloudEvent again.
The single-response recorder and batch response observer also unwrap to their
underlying writers for `http.ResponseController`, forwarding
deadline/full-duplex controls and `FlushError` only when the underlying writer
supports them. Direct `http.Flusher` and `http.Hijacker` exposure remains
capability-specific.

```go
import "github.com/openjobspec/ojs-cloudevents-bridge/middleware"

mux := http.NewServeMux()
mux.Handle("/jobs", ojsHandler)

handler := middleware.CloudEventInterceptor(
    middleware.WithBridgeOptions(
        bridge.WithTypeMap(map[string]string{
            "com.stripe.charge.succeeded": "billing.process_charge",
        }),
        bridge.WithAllowedTypes("com.stripe.charge.succeeded"),
    ),
)(mux)

http.ListenAndServe(":8080", handler)
```

For a single CloudEvent (structured or binary mode), `WithFilter` and
`WithAllowedTypes` are evaluated before the downstream enqueue handler. An
excluded event is not enqueued and receives `204 No Content`. Structured
batch filtering keeps its existing batch behavior.

#### Deduplication (CE-012)

Every `CloudEventInterceptor` instance deduplicates on the CloudEvent
`(source, id)` pair by default (spec § 8.4): a request whose pair has
already been committed is not forwarded again. A pair actively reserved by
another request is retryable, not acknowledged as processed.

- A single committed duplicate (structured or binary mode) is acknowledged with
  `204 No Content` and `X-OJS-Duplicate: true`.
- A committed duplicate batch element is skipped and reported via
  `X-OJS-Batch-Duplicate-Count`/`X-OJS-Batch-Duplicates`, independent of the
  existing `X-OJS-Batch-Failure-Count`/`X-OJS-Batch-Failures` used for
  parse/conversion failures. A batch whose valid elements are all duplicates
  returns `204 No Content` without forwarding, like an all-filtered batch.
- A single in-flight occurrence returns retryable JSON `503 Service
  Unavailable` with `Retry-After`; it never receives a duplicate
  acknowledgment. A batch records each in-flight occurrence as an
  `in_flight` batch failure while forwarding any other eligible entries. If
  none can proceed, it returns JSON `503` with `Retry-After`.
- A failed downstream attempt releases its reservation, so the same
  occurrence can be retried; a successful one (2xx) is committed and
  suppressed for the configured TTL. A handler that returns normally without
  calling `Write` or `WriteHeader` completes an implicit `200 OK` and commits
  on the non-passthrough single and batch paths. A final 2xx observed before a
  response `Flush` also commits. A bare `Flush`, panic, non-2xx response, 101
  Switching Protocols, or hijacked connection releases; the latter two are
  protocol takeovers whose outcome cannot be trusted.
- The bounded default store never evicts an unexpired committed key: once it
  is full (after pruning expired entries) a new reservation is refused and the
  request receives a bounded `503 Service Unavailable` rather than enqueueing
  without idempotency protection.

```go
handler := middleware.CloudEventInterceptor(
    middleware.WithBridgeOptions(bridge.WithTypeMap(typeMap)),
    middleware.WithDeduplicationTTL(5*time.Minute),     // default transport retry window
    middleware.WithDeduplicationCapacity(100_000),      // bounded in-memory default
    // middleware.WithDeduplicator(myStore),            // inject a custom store
    // middleware.WithDeduplicator(nil),                // disable deduplication
)(mux)
```

The built-in `middleware.MemoryDeduplicator` is bounded (capacity) and
TTL-based. Its process-local defaults cover short transport retries, not
durable delivery retention. It never evicts an unexpired committed key: at
capacity, `Reserve` returns `middleware.ReserveAtCapacity` and the middleware
responds `503`.
Internally it retains only a fixed 32-byte SHA-256 digest of the
length-delimited decoded `(source, id)` values, never the raw
attacker-controlled strings. Custom stores still receive the unchanged
semantic `middleware.DeduplicationKey` through the injected interface.
Implement `middleware.Deduplicator` -- whose `Reserve` returns a
`middleware.ReserveOutcome` (`ReserveAcquired`/`ReserveDuplicate`/
`ReserveInFlight`/`ReserveAtCapacity`) -- to back deduplication with shared
external storage (for example Redis) across multiple interceptor instances.
Use an injected/external store for retention longer than transport retry
windows or for high-volume delivery.

### Webhook Signing

```go
signer := middleware.NewWebhookSignerWithSecrets(
    []byte(os.Getenv("OJS_WEBHOOK_SECRET_CURRENT")),
    []byte(os.Getenv("OJS_WEBHOOK_SECRET_PREVIOUS")),
)
```

Empty secret values are ignored during construction and can never authorize an
empty-key HMAC. If no non-empty secret remains, signing methods return empty
results and all verification methods reject. During rotation, the first
non-empty secret signs and every non-empty configured secret can verify.

## Mapping Rules

### OJS Event → CloudEvent (§ 5)

| OJS Attribute | CloudEvents Attribute | Rule |
|---|---|---|
| `type` | `type` | Required, non-empty; prefixed with `org.openjobspec.` |
| `source` | `source` | Required: preserved if non-empty, else `WithSource` is required (no implicit default) |
| `subject` | `subject` | Job ID |
| `time` | `time` | Required, non-zero; direct (RFC 3339) |
| `data` | `data` | Pass-through |
| producer occurrence ID | `id` | Required via `WithEventID` or batch resolver |

### CloudEvent → OJS Job (§ 6)

| CloudEvents Attribute | OJS Attribute | Rule |
|---|---|---|
| `type` | `type` | Strip `org.openjobspec.trigger.` (or `WithTriggerTypePrefix`) or use explicit mapping |
| `id` | `meta.trigger_event_id` | Traceability |
| `source` | `meta.trigger_source` | Traceability |
| `data` | `args` | Pass-through (default) |
| `subject` | `meta.trigger_subject` | Optional |
| `time` | `meta.trigger_time` | Optional |

## License

See [LICENSE](../LICENSE).
