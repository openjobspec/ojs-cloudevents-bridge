// Package bridge provides bidirectional mapping between OJS jobs/events and CloudEvents.
package bridge

import (
	"fmt"

	ojs "github.com/openjobspec/ojs-go-sdk"
)

const (
	// DefaultTypePrefix is the CloudEvents type prefix for OJS events.
	DefaultTypePrefix = "org.openjobspec."

	// TriggerTypePrefix is the default prefix stripped from CloudEvent types
	// when converting to OJS job types.
	TriggerTypePrefix = "org.openjobspec.trigger."

	// DefaultSource is retained only for external compatibility: earlier
	// versions of this bridge used it as an implicit fallback source for
	// EventToCloudEvent/JobToCloudEvent when no source was configured or
	// available. Existing code that references bridge.DefaultSource
	// directly still compiles, but the bridge itself no longer emits it
	// implicitly -- a self-declared placeholder is not a normative
	// CloudEvents producer identity (spec § 5.3: "The source URI MUST
	// uniquely identify the OJS backend instance"). EventToCloudEvent and
	// JobToCloudEvent instead require an explicit WithSource or (for
	// EventToCloudEvent only) a non-empty upstream evt.Source, returning a
	// clear error otherwise; see resolveSource.
	DefaultSource = "ojs://default"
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
	source string
	// sourceSet records whether WithSource was explicitly applied, so an
	// explicit override can be distinguished from the zero-value default.
	// resolveSource uses this to decide outbound source precedence.
	sourceSet         bool
	typePrefix        string
	triggerTypePrefix string
	eventID           *string
	// eventIDResolver supplies an authoritative occurrence ID for each event
	// selected by FilterEvents.
	eventIDResolver func(ojs.Event) (string, error)
	// typeMap maps CloudEvent types to OJS job types for trigger mode.
	typeMap map[string]string
	// filter controls which events are bridged. nil means bridge all.
	filter FilterFunc
}

func defaults() config {
	return config{
		typePrefix:        DefaultTypePrefix,
		triggerTypePrefix: TriggerTypePrefix,
	}
}

func applyOptions(opts ...Option) config {
	cfg := defaults()
	for _, opt := range opts {
		opt(&cfg)
	}
	return cfg
}

// WithSource sets the source URI for generated CloudEvents. It always takes
// precedence over an upstream OJS event's own non-empty Source and over
// DefaultSource: see resolveSource for the full outbound precedence order.
func WithSource(source string) Option {
	return func(c *config) {
		c.source = source
		c.sourceSet = true
	}
}

// WithTypePrefix overrides the outbound CloudEvent type prefix used by
// EventToCloudEvent and JobToCloudEvent. It does not affect inbound trigger
// conversion; use WithTriggerTypePrefix for a custom trigger namespace.
func WithTypePrefix(prefix string) Option {
	return func(c *config) { c.typePrefix = prefix }
}

// WithTriggerTypePrefix overrides the inbound CloudEvent trigger prefix
// stripped by CloudEventToJob and FilterCloudEvents. The default is
// TriggerTypePrefix. An empty prefix disables implicit prefix stripping, so
// only explicitly mapped CloudEvent types can be converted.
func WithTriggerTypePrefix(prefix string) Option {
	return func(c *config) { c.triggerTypePrefix = prefix }
}

// WithEventID sets the CloudEvent id for one outbound occurrence.
//
// The value is used verbatim and must be non-empty. Leading or trailing
// whitespace is rejected because CloudEvents SetID trims it, and silently
// accepting that normalization would break authoritative ID preservation.
// Because a CloudEvent id identifies one occurrence, this option must not be
// reused for a batch or a long-lived conversion path. FilterEvents rejects it
// when more than one event would be converted.
func WithEventID(id string) Option {
	return func(c *config) {
		c.eventID = &id
		c.eventIDResolver = nil
	}
}

// WithEventIDResolver supplies an authoritative CloudEvent occurrence ID for
// each OJS Event selected by FilterEvents. The resolver is called in input
// order and must return a non-empty ID. It is intended for batch conversion;
// direct EventToCloudEvent and JobToCloudEvent calls require WithEventID.
//
// WithEventID and WithEventIDResolver are mutually exclusive; when both are
// supplied, the last option wins.
func WithEventIDResolver(resolver func(ojs.Event) (string, error)) Option {
	return func(c *config) {
		c.eventID = nil
		c.eventIDResolver = resolver
	}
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

// resolveSource applies the outbound CloudEvent source precedence shared by
// EventToCloudEvent and JobToCloudEvent: an explicit WithSource override
// always wins; otherwise a non-empty upstream source (an ojs.Event's own
// Source field) is preserved so the original producer identity survives the
// bridge. Neither mapper may fabricate a source: upstreamSource is "" for
// mappers with no upstream source concept at all (ojs.Job has no Source
// field), so JobToCloudEvent always requires an explicit WithSource;
// An explicit WithSource must itself be non-empty. EventToCloudEvent returns
// an error when no valid explicit or upstream source is available, since
// DefaultSource is no longer emitted implicitly (see its doc comment).
func resolveSource(cfg config, upstreamSource string) (string, error) {
	if cfg.sourceSet {
		if cfg.source == "" {
			return "", fmt.Errorf("bridge: authoritative CloudEvent source must not be empty")
		}
		return cfg.source, nil
	}
	if upstreamSource != "" {
		return upstreamSource, nil
	}
	return "", fmt.Errorf("bridge: authoritative CloudEvent source is required; supply WithSource or a non-empty upstream source")
}
