// Package bridge provides bidirectional mapping between OJS jobs/events and CloudEvents.
package bridge

import (
	"encoding/json"
	"fmt"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2/event"
	ojs "github.com/openjobspec/ojs-go-sdk"
)

const (
	// DefaultTypePrefix is the CloudEvents type prefix for OJS events.
	DefaultTypePrefix = "org.openjobspec."

	// TriggerTypePrefix is the default prefix stripped from CloudEvent types
	// when converting to OJS job types.
	TriggerTypePrefix = "org.openjobspec.trigger."

	// DefaultSource is the default source URI for generated CloudEvents.
	DefaultSource = "ojs://default"

	ceSpecVersion      = "1.0"
	ceDataContentType  = "application/json"
)

// EnqueueRequest represents an OJS job enqueue request derived from a CloudEvent.
type EnqueueRequest struct {
	Type  string         `json:"type"`
	Args  map[string]any `json:"args,omitempty"`
	Queue string         `json:"queue,omitempty"`
	Meta  map[string]any `json:"meta,omitempty"`
}

// Option configures the bridge behavior.
type Option func(*config)

// FilterFunc determines whether an event should be bridged.
// Return true to include the event, false to skip it.
type FilterFunc func(eventType string) bool

type config struct {
	source     string
	typePrefix string
	// typeMap maps CloudEvent types to OJS job types for trigger mode.
	typeMap map[string]string
	// filter controls which events are bridged. nil means bridge all.
	filter FilterFunc
}

func defaults() config {
	return config{
		source:     DefaultSource,
		typePrefix: DefaultTypePrefix,
	}
}

// WithSource sets the source URI for generated CloudEvents.
func WithSource(source string) Option {
	return func(c *config) { c.source = source }
}

// WithTypePrefix overrides the default type prefix.
func WithTypePrefix(prefix string) Option {
	return func(c *config) { c.typePrefix = prefix }
}

// WithTypeMap sets an explicit CloudEvent type → OJS job type mapping table.
func WithTypeMap(m map[string]string) Option {
	return func(c *config) { c.typeMap = m }
}

// WithFilter sets a filter function that controls which events are bridged.
// Events for which the filter returns false are silently skipped.
func WithFilter(f FilterFunc) Option {
	return func(c *config) { c.filter = f }
}

// WithAllowedTypes sets a filter that only allows the specified event types.
func WithAllowedTypes(types ...string) Option {
	allowed := make(map[string]bool, len(types))
	for _, t := range types {
		allowed[t] = true
	}
	return WithFilter(func(eventType string) bool {
		return allowed[eventType]
	})
}

// EventToCloudEvent converts an OJS Event to a CloudEvent.
// Mapping per spec § 5.1: type is prefixed, id/time/source/subject are direct mapped.
func EventToCloudEvent(evt ojs.Event, opts ...Option) (cloudevents.Event, error) {
	cfg := defaults()
	for _, o := range opts {
		o(&cfg)
	}

	ce := cloudevents.New(ceSpecVersion)
	ce.SetType(cfg.typePrefix + evt.Type)
	ce.SetSource(cfg.source)
	ce.SetTime(evt.Time)
	ce.SetSubject(evt.Subject)
	ce.SetDataContentType(ceDataContentType)

	if evt.Data != nil {
		if err := ce.SetData(ceDataContentType, evt.Data); err != nil {
			return ce, fmt.Errorf("bridge: failed to set CloudEvent data: %w", err)
		}
	}
	return ce, nil
}

// JobToCloudEvent converts an OJS Job to a CloudEvent representing a job lifecycle event.
// The job's state is used to derive the event type (e.g., "completed" → "org.openjobspec.job.completed").
func JobToCloudEvent(job ojs.Job, opts ...Option) (cloudevents.Event, error) {
	cfg := defaults()
	for _, o := range opts {
		o(&cfg)
	}

	ce := cloudevents.New(ceSpecVersion)
	ce.SetID(job.ID)
	ce.SetType(cfg.typePrefix + "job." + string(job.State))
	ce.SetSource(cfg.source)
	ce.SetSubject(job.ID)
	ce.SetDataContentType(ceDataContentType)

	if job.CreatedAt != nil {
		ce.SetTime(*job.CreatedAt)
	} else {
		ce.SetTime(time.Now().UTC())
	}

	data := map[string]any{
		"job_type": job.Type,
		"queue":    job.Queue,
		"attempt":  job.Attempt,
	}
	if job.Args != nil {
		data["args"] = map[string]any(job.Args)
	}
	if job.Meta != nil {
		data["meta"] = job.Meta
	}
	if err := ce.SetData(ceDataContentType, data); err != nil {
		return ce, fmt.Errorf("bridge: failed to set CloudEvent data: %w", err)
	}
	return ce, nil
}

// CloudEventToJob converts an incoming CloudEvent to an OJS EnqueueRequest.
// Mapping per spec § 6.1: type is resolved via mapping table or prefix stripping,
// data becomes args, CE metadata is stored in meta for traceability.
func CloudEventToJob(ce cloudevents.Event, opts ...Option) (*EnqueueRequest, error) {
	cfg := defaults()
	for _, o := range opts {
		o(&cfg)
	}

	// Resolve job type
	jobType, err := resolveJobType(ce.Type(), cfg)
	if err != nil {
		return nil, err
	}

	// Extract args from data (pass-through mode)
	var args map[string]any
	if len(ce.Data()) > 0 {
		if err := json.Unmarshal(ce.Data(), &args); err != nil {
			return nil, fmt.Errorf("bridge: failed to unmarshal CloudEvent data: %w", err)
		}
	}

	// Build traceability metadata per spec § 6.1
	meta := map[string]any{
		"trigger_event_id": ce.ID(),
		"trigger_source":   ce.Source(),
	}
	if ce.Subject() != "" {
		meta["trigger_subject"] = ce.Subject()
	}
	if !ce.Time().IsZero() {
		meta["trigger_time"] = ce.Time().Format(time.RFC3339)
	}

	req := &EnqueueRequest{
		Type:  jobType,
		Args:  args,
		Queue: ce.Subject(),
		Meta:  meta,
	}
	return req, nil
}

// resolveJobType determines the OJS job type from a CloudEvent type.
// Explicit mapping table takes precedence over prefix stripping (spec § 6.2).
func resolveJobType(ceType string, cfg config) (string, error) {
	if cfg.typeMap != nil {
		if jt, ok := cfg.typeMap[ceType]; ok {
			return jt, nil
		}
	}

	// Try trigger prefix stripping
	if len(ceType) > len(TriggerTypePrefix) && ceType[:len(TriggerTypePrefix)] == TriggerTypePrefix {
		return ceType[len(TriggerTypePrefix):], nil
	}

	// Try configured prefix stripping
	if len(ceType) > len(cfg.typePrefix) && ceType[:len(cfg.typePrefix)] == cfg.typePrefix {
		return ceType[len(cfg.typePrefix):], nil
	}

	return "", fmt.Errorf("bridge: cannot resolve OJS job type from CloudEvent type %q (no mapping and no recognized prefix)", ceType)
}

// FilterEvents converts a batch of OJS Events to CloudEvents, applying the filter
// to skip events that don't match. Useful for selectively bridging only specific
// event types (e.g., only "job.completed" and "job.failed").
func FilterEvents(events []ojs.Event, opts ...Option) ([]cloudevents.Event, error) {
	cfg := defaults()
	for _, o := range opts {
		o(&cfg)
	}

	var result []cloudevents.Event
	for _, evt := range events {
		if cfg.filter != nil && !cfg.filter(evt.Type) {
			continue
		}
		ce, err := EventToCloudEvent(evt, opts...)
		if err != nil {
			return result, err
		}
		result = append(result, ce)
	}
	return result, nil
}

// FilterCloudEvents converts a batch of CloudEvents to OJS EnqueueRequests,
// applying the filter to skip events that don't match.
func FilterCloudEvents(events []cloudevents.Event, opts ...Option) ([]*EnqueueRequest, error) {
	cfg := defaults()
	for _, o := range opts {
		o(&cfg)
	}

	var result []*EnqueueRequest
	for _, ce := range events {
		if cfg.filter != nil && !cfg.filter(ce.Type()) {
			continue
		}
		req, err := CloudEventToJob(ce, opts...)
		if err != nil {
			return result, err
		}
		result = append(result, req)
	}
	return result, nil
}

