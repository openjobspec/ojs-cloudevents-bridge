# ojs-cloudevents-bridge
[![Stability: beta](https://img.shields.io/badge/stability-beta-yellow.svg)](https://github.com/openjobspec/openjobspec/blob/main/STABILITY.md)

Bidirectional CloudEvents ↔ OJS mapping bridge for [Open Job Spec](https://github.com/openjobspec).

Implements the mapping rules defined in the [OJS CloudEvents Interoperability spec](../spec/spec/ojs-cloudevents-interop.md).

## Installation

```bash
go get github.com/openjobspec/ojs-cloudevents-bridge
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
)
// ce is a CloudEvents v1.0 event ready to publish
```

### Convert OJS Job → CloudEvent

```go
ce, err := bridge.JobToCloudEvent(job,
    bridge.WithSource("ojs://my-service/prod"),
)
```

### Convert CloudEvent → OJS Enqueue Request

```go
// With explicit type mapping
req, err := bridge.CloudEventToJob(cloudEvent,
    bridge.WithTypeMap(map[string]string{
        "com.stripe.charge.succeeded": "billing.process_charge",
    }),
)
// req.Type == "billing.process_charge"
// req.Meta contains trigger traceability fields
```

### HTTP Middleware

Intercept incoming CloudEvents (`Content-Type: application/cloudevents+json`) and convert them to OJS enqueue requests:

```go
import "github.com/openjobspec/ojs-cloudevents-bridge/middleware"

mux := http.NewServeMux()
mux.Handle("/jobs", ojsHandler)

handler := middleware.CloudEventInterceptor(
    middleware.WithBridgeOptions(
        bridge.WithTypeMap(map[string]string{
            "com.stripe.charge.succeeded": "billing.process_charge",
        }),
    ),
)(mux)

http.ListenAndServe(":8080", handler)
```

## Mapping Rules

### OJS Event → CloudEvent (§ 5)

| OJS Attribute | CloudEvents Attribute | Rule |
|---|---|---|
| `type` | `type` | Prefix with `org.openjobspec.` |
| `source` | `source` | Backend deployment URI |
| `subject` | `subject` | Job ID |
| `time` | `time` | Direct (RFC 3339) |
| `data` | `data` | Pass-through |

### CloudEvent → OJS Job (§ 6)

| CloudEvents Attribute | OJS Attribute | Rule |
|---|---|---|
| `type` | `type` | Strip prefix or use mapping table |
| `id` | `meta.trigger_event_id` | Traceability |
| `source` | `meta.trigger_source` | Traceability |
| `data` | `args` | Pass-through (default) |
| `subject` | `meta.trigger_subject` | Optional |
| `time` | `meta.trigger_time` | Optional |

## License

See [LICENSE](../LICENSE).
