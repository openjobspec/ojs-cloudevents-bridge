package bridge

import (
	"errors"
	"fmt"

	cloudevents "github.com/cloudevents/sdk-go/v2/event"
	ojs "github.com/openjobspec/ojs-go-sdk"
)

// FilterEvents converts a batch of OJS Events to CloudEvents, applying the
// filter to skip events that don't match. Each selected event requires an
// authoritative occurrence ID from WithEventIDResolver; WithEventID is allowed
// only when exactly one event is selected. Resolver calls and successful
// results preserve input order, and a resolver failure returns the successful
// prefix plus the wrapped original error.
func FilterEvents(events []ojs.Event, opts ...Option) ([]cloudevents.Event, error) {
	cfg := applyOptions(opts...)
	type selectedEvent struct {
		index int
		event ojs.Event
	}
	var selected []selectedEvent
	for index, evt := range events {
		if cfg.filter == nil || cfg.filter(evt.Type) {
			selected = append(selected, selectedEvent{index: index, event: evt})
		}
	}
	if len(selected) == 0 {
		return nil, nil
	}

	if cfg.eventID != nil {
		if len(selected) > 1 {
			return nil, fmt.Errorf(
				"bridge: WithEventID is single-occurrence only and cannot convert %d events; supply WithEventIDResolver for batch conversion",
				len(selected),
			)
		}
		ce, err := EventToCloudEvent(selected[0].event, opts...)
		if err != nil {
			return nil, err
		}
		return []cloudevents.Event{ce}, nil
	}
	if cfg.eventIDResolver == nil {
		return nil, fmt.Errorf(
			"bridge: authoritative CloudEvent occurrence ids are required; supply WithEventIDResolver for batch conversion",
		)
	}

	result := make([]cloudevents.Event, 0, len(selected))
	for _, item := range selected {
		eventID, err := cfg.eventIDResolver(item.event)
		if err != nil {
			return result, fmt.Errorf(
				"bridge: resolve CloudEvent occurrence id for event at index %d with type %q: %w",
				item.index,
				item.event.Type,
				err,
			)
		}
		if eventID == "" {
			return result, fmt.Errorf(
				"bridge: event ID resolver returned an empty occurrence id for event at index %d with type %q",
				item.index,
				item.event.Type,
			)
		}
		eventOpts := append([]Option(nil), opts...)
		eventOpts = append(eventOpts, WithEventID(eventID))
		ce, err := EventToCloudEvent(item.event, eventOpts...)
		if err != nil {
			return result, err
		}
		result = append(result, ce)
	}
	return result, nil
}

// FilterCloudEvents converts a batch of CloudEvents to OJS EnqueueRequests,
// applying the filter to skip valid events that don't match. Every event is
// structurally validated before filtering, then each selected event is
// converted independently: successful conversions are returned in their
// original relative order, and a failure for one event never blocks the rest
// of the batch. Failures are joined (errors.Join) as
// *CloudEventConversionError values so callers can recover the exact index
// and type of each failing event rather than parsing error text.
func FilterCloudEvents(events []cloudevents.Event, opts ...Option) ([]*EnqueueRequest, error) {
	cfg := applyOptions(opts...)

	var result []*EnqueueRequest
	var conversionErrors []error
	for index, ce := range events {
		if err := ce.Validate(); err != nil {
			conversionErrors = append(conversionErrors, &CloudEventConversionError{
				Index: index,
				Type:  ce.Type(),
				Err:   fmt.Errorf("bridge: invalid CloudEvent: %w", err),
			})
			continue
		}
		if cfg.filter != nil && !cfg.filter(ce.Type()) {
			continue
		}
		req, err := CloudEventToJob(ce, opts...)
		if err != nil {
			conversionErrors = append(conversionErrors, &CloudEventConversionError{
				Index: index,
				Type:  ce.Type(),
				Err:   err,
			})
			continue
		}
		result = append(result, req)
	}
	return result, errors.Join(conversionErrors...)
}

// CloudEventConversionError describes one CloudEvent within a
// FilterCloudEvents input slice that could not be converted to an OJS
// EnqueueRequest. Index and Type identify its exact position and CloudEvent
// type so callers (e.g. the CloudEvents batch middleware) can report or
// correlate each failure precisely instead of parsing the aggregate error
// text produced by errors.Join.
type CloudEventConversionError struct {
	// Index is the position of the failing CloudEvent in the slice passed
	// to FilterCloudEvents.
	Index int
	// Type is the failing CloudEvent's Type() at the time of conversion.
	Type string
	// Err is the underlying conversion error.
	Err error
}

func (e *CloudEventConversionError) Error() string {
	return fmt.Sprintf("bridge: CloudEvent at index %d with type %q: %v", e.Index, e.Type, e.Err)
}

// Unwrap exposes the underlying conversion error to errors.Is/errors.As.
func (e *CloudEventConversionError) Unwrap() error { return e.Err }
