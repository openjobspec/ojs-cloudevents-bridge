package bridge

import (
	"fmt"
	"strings"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2/event"
	ojs "github.com/openjobspec/ojs-go-sdk"
)

const (
	ceSpecVersion     = "1.0"
	ceDataContentType = "application/json"
)

// EventToCloudEvent converts an OJS Event to a CloudEvent.
// Mapping per spec § 5.1: type is prefixed, time/subject are direct mapped.
// The emitted source follows resolveSource's precedence: an explicit
// WithSource override always wins; otherwise a non-empty evt.Source is
// preserved. Because ojs.Event has no event ID field, callers must supply
// the authoritative occurrence ID with WithEventID; this bridge refuses to
// invent one from mutable event content. evt.Type and evt.Time are likewise
// required and returned as clear errors rather than silently accepted: an
// empty type would otherwise produce a CloudEvent type equal to the bare
// configured prefix (never structurally invalid, so Validate() would not
// catch it), and a zero time would silently omit the occurrence's
// required timestamp (time is CloudEvents-optional, so Validate() would not
// catch that either) instead of surfacing the incomplete upstream event.
// evt.Source is likewise required -- directly or via WithSource -- since
// DefaultSource is no longer emitted implicitly; see its doc comment.
func EventToCloudEvent(evt ojs.Event, opts ...Option) (cloudevents.Event, error) {
	if evt.Type == "" {
		return cloudevents.Event{}, fmt.Errorf("bridge: cannot convert OJS event to CloudEvent: missing event type")
	}
	if evt.Time.IsZero() {
		return cloudevents.Event{}, fmt.Errorf("bridge: cannot convert OJS event %q to CloudEvent: missing authoritative occurrence time", evt.Type)
	}

	cfg := applyOptions(opts...)
	eventID, err := requiredEventID(cfg)
	if err != nil {
		return cloudevents.Event{}, err
	}
	source, err := resolveSource(cfg, evt.Source)
	if err != nil {
		return cloudevents.Event{}, err
	}

	ce := cloudevents.New(ceSpecVersion)
	ce.SetID(eventID)
	ce.SetType(cfg.typePrefix + evt.Type)
	ce.SetSource(source)
	ce.SetTime(evt.Time)
	ce.SetSubject(evt.Subject)
	ce.SetDataContentType(ceDataContentType)

	if evt.Data != nil {
		if err := ce.SetData(ceDataContentType, evt.Data); err != nil {
			return ce, fmt.Errorf("bridge: failed to set CloudEvent data: %w", err)
		}
	}

	if err := ce.Validate(); err != nil {
		return ce, fmt.Errorf("bridge: generated invalid CloudEvent: %w", err)
	}
	return ce, nil
}

// JobToCloudEvent converts an OJS Job into a schema-compliant lifecycle
// occurrence when the job envelope contains every required field and an
// authoritative occurrence timestamp.
//
// The job ID is retained as the CloudEvent subject. Callers must supply the
// authoritative lifecycle occurrence ID with WithEventID; the job ID and
// projected content are not occurrence identity. States whose event schema
// needs facts unavailable from ojs.Job are rejected rather than emitting
// incomplete events.
func JobToCloudEvent(job ojs.Job, opts ...Option) (cloudevents.Event, error) {
	cfg := applyOptions(opts...)
	eventID, err := requiredEventID(cfg)
	if err != nil {
		return cloudevents.Event{}, err
	}
	// ojs.Job carries no upstream source of its own (unlike ojs.Event, which
	// can supply one), so resolveSource errors unless an explicit WithSource
	// is supplied: DefaultSource is no longer emitted implicitly.
	source, err := resolveSource(cfg, "")
	if err != nil {
		return cloudevents.Event{}, err
	}
	eventName, eventTime, data, err := projectJobLifecycleOccurrence(job)
	if err != nil {
		return cloudevents.Event{}, err
	}

	ce := cloudevents.New(ceSpecVersion)
	ce.SetID(eventID)
	ce.SetType(cfg.typePrefix + eventName)
	ce.SetSource(source)
	ce.SetSubject(job.ID)
	ce.SetTime(eventTime)
	ce.SetDataContentType(ceDataContentType)

	if err := ce.SetData(ceDataContentType, data); err != nil {
		return ce, fmt.Errorf("bridge: failed to set %s CloudEvent data: %w", eventName, err)
	}

	if err := ce.Validate(); err != nil {
		return ce, fmt.Errorf("bridge: generated invalid CloudEvent: %w", err)
	}
	return ce, nil
}

func requiredEventID(cfg config) (string, error) {
	if cfg.eventID == nil {
		return "", fmt.Errorf("bridge: authoritative CloudEvent occurrence id is required; supply WithEventID")
	}
	if *cfg.eventID == "" {
		return "", fmt.Errorf("bridge: authoritative CloudEvent occurrence id must not be empty")
	}
	if strings.TrimSpace(*cfg.eventID) != *cfg.eventID {
		return "", fmt.Errorf(
			"bridge: authoritative CloudEvent occurrence id must not have leading or trailing whitespace; WithEventID must be preserved exactly",
		)
	}
	return *cfg.eventID, nil
}

func projectJobLifecycleOccurrence(job ojs.Job) (string, time.Time, map[string]any, error) {
	context := fmt.Sprintf("bridge: cannot convert job %q in state %q", job.ID, job.State)
	if job.ID == "" {
		return "", time.Time{}, nil, fmt.Errorf("%s: missing job id", context)
	}
	if job.Type == "" {
		return "", time.Time{}, nil, fmt.Errorf("%s: missing job type", context)
	}
	if job.Queue == "" {
		return "", time.Time{}, nil, fmt.Errorf("%s: missing queue", context)
	}

	switch job.State {
	case ojs.JobStateAvailable:
		if job.EnqueuedAt == nil || job.EnqueuedAt.IsZero() {
			return "", time.Time{}, nil, fmt.Errorf("%s: missing authoritative enqueued_at timestamp", context)
		}
		eventTime := job.EnqueuedAt.UTC()
		if job.CreatedAt != nil && !job.CreatedAt.IsZero() && eventTime.Before(job.CreatedAt.UTC()) {
			return "", time.Time{}, nil, fmt.Errorf("%s: enqueued_at timestamp cannot precede created_at", context)
		}
		data := map[string]any{
			"job_type": job.Type,
			"queue":    job.Queue,
			"priority": job.Priority,
		}
		if job.ScheduledAt != nil && !job.ScheduledAt.IsZero() {
			if eventTime.Before(job.ScheduledAt.UTC()) {
				return "", time.Time{}, nil, fmt.Errorf("%s: authoritative enqueue occurrence timestamp cannot precede scheduled_at", context)
			}
			data["scheduled_at"] = formatEventTimestamp(*job.ScheduledAt)
		}
		return "job.enqueued", eventTime, data, nil

	case ojs.JobStateScheduled:
		if job.ScheduledAt == nil || job.ScheduledAt.IsZero() {
			return "", time.Time{}, nil, fmt.Errorf("%s: missing scheduled_at timestamp", context)
		}
		if job.CreatedAt == nil || job.CreatedAt.IsZero() {
			return "", time.Time{}, nil, fmt.Errorf("%s: missing authoritative created_at event timestamp", context)
		}
		if !job.ScheduledAt.After(*job.CreatedAt) {
			return "", time.Time{}, nil, fmt.Errorf("%s: scheduled_at timestamp must be after created_at", context)
		}
		return "job.scheduled", job.CreatedAt.UTC(), map[string]any{
			"job_type":     job.Type,
			"queue":        job.Queue,
			"scheduled_at": formatEventTimestamp(*job.ScheduledAt),
		}, nil

	case ojs.JobStateCompleted:
		if job.CreatedAt == nil || job.CreatedAt.IsZero() {
			return "", time.Time{}, nil, fmt.Errorf("%s: missing created_at timestamp", context)
		}
		if job.StartedAt == nil || job.StartedAt.IsZero() {
			return "", time.Time{}, nil, fmt.Errorf("%s: missing started_at timestamp", context)
		}
		if job.CompletedAt == nil || job.CompletedAt.IsZero() {
			return "", time.Time{}, nil, fmt.Errorf("%s: missing completed_at timestamp", context)
		}
		if job.Attempt < 1 {
			return "", time.Time{}, nil, fmt.Errorf("%s: attempt must be positive", context)
		}
		if job.StartedAt.Before(*job.CreatedAt) {
			return "", time.Time{}, nil, fmt.Errorf("%s: started_at timestamp cannot precede created_at", context)
		}
		if job.CompletedAt.Before(*job.StartedAt) {
			return "", time.Time{}, nil, fmt.Errorf("%s: completed_at timestamp cannot precede started_at", context)
		}
		data := map[string]any{
			"job_type":    job.Type,
			"queue":       job.Queue,
			"duration_ms": job.CompletedAt.Sub(*job.StartedAt).Milliseconds(),
			"attempt":     job.Attempt,
		}
		if job.Result != nil {
			data["result"] = job.Result
		}
		return "job.completed", job.CompletedAt.UTC(), data, nil

	case ojs.JobStateCancelled:
		if job.CreatedAt == nil || job.CreatedAt.IsZero() {
			return "", time.Time{}, nil, fmt.Errorf("%s: missing created_at timestamp", context)
		}
		if job.CancelledAt == nil || job.CancelledAt.IsZero() {
			return "", time.Time{}, nil, fmt.Errorf("%s: missing cancelled_at timestamp", context)
		}
		if job.CancelledAt.Before(*job.CreatedAt) {
			return "", time.Time{}, nil, fmt.Errorf("%s: cancelled_at timestamp cannot precede created_at", context)
		}
		data := map[string]any{
			"job_type": job.Type,
			"queue":    job.Queue,
		}
		return "job.cancelled", job.CancelledAt.UTC(), data, nil

	case ojs.JobStateDiscarded:
		if job.DiscardedAt == nil || job.DiscardedAt.IsZero() {
			return "", time.Time{}, nil, fmt.Errorf("%s: missing discarded_at timestamp", context)
		}
		if job.Attempt < 1 {
			return "", time.Time{}, nil, fmt.Errorf("%s: total attempts must be positive", context)
		}
		if job.Error == nil {
			return "", time.Time{}, nil, fmt.Errorf("%s: missing final error", context)
		}
		if job.Error.Code == "" || job.Error.Message == "" {
			return "", time.Time{}, nil, fmt.Errorf("%s: final error requires code and message", context)
		}
		if job.CreatedAt != nil && !job.CreatedAt.IsZero() && job.DiscardedAt.Before(*job.CreatedAt) {
			return "", time.Time{}, nil, fmt.Errorf("%s: discarded_at timestamp cannot precede created_at", context)
		}
		lastError := map[string]any{
			"code":      job.Error.Code,
			"message":   job.Error.Message,
			"retryable": job.Error.Retryable,
		}
		if job.Error.Details != nil {
			lastError["details"] = job.Error.Details
		}
		return "job.discarded", job.DiscardedAt.UTC(), map[string]any{
			"job_type":       job.Type,
			"queue":          job.Queue,
			"total_attempts": job.Attempt,
			"last_error":     lastError,
		}, nil

	default:
		return "", time.Time{}, nil, fmt.Errorf("%s: unsupported lifecycle state", context)
	}
}

func formatEventTimestamp(value time.Time) string {
	return value.UTC().Format(time.RFC3339Nano)
}
