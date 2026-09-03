// Package middleware provides HTTP middleware for CloudEvents ↔ OJS interoperability.
package middleware

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"mime"
	"net/http"
	"net/textproto"
	"strconv"
	"strings"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2/event"
	"github.com/openjobspec/ojs-cloudevents-bridge/bridge"
	ojs "github.com/openjobspec/ojs-go-sdk"
)

const (
	contentTypeCE   = "application/cloudevents+json"
	contentTypeJSON = "application/json"

	// jobEnqueuedEventName is the unprefixed OJS event type for a transformed
	// enqueue response. The configured (or default) bridge type prefix is
	// applied by bridge.EventToCloudEvent, so custom prefixes are honored.
	jobEnqueuedEventName  = "job.enqueued"
	jobScheduledEventName = "job.scheduled"

	// enqueueResponseCorrelationField retains the complete downstream payload
	// without mixing transport-specific response fields into required
	// lifecycle fields.
	enqueueResponseCorrelationField = "enqueue_response"

	// DefaultMaxBodyBytes bounds how large an unauthenticated request body
	// CloudEventInterceptor will buffer in memory before it has validated
	// anything about the request, for both a single structured CloudEvent
	// (application/cloudevents+json) and a CloudEvents batch
	// (application/cloudevents-batch+json). It matches the batch body limit
	// suggested by spec § 10.2 and applies uniformly so a single event
	// cannot be used to exhaust memory either. See AUDIT.md.
	DefaultMaxBodyBytes = 1 << 20 // 1 MiB
)

var transformedRepresentationHeaders = []string{
	"ETag",
	"Content-MD5",
	"Digest",
	"Content-Digest",
	"Repr-Digest",
	"Content-Range",
	"Accept-Ranges",
	"Last-Modified",
}

var rewrittenRequestRepresentationHeaders = append(
	append([]string(nil), transformedRepresentationHeaders...),
	"Content-Encoding",
	"Content-Length",
)

// Option configures the middleware.
type Option func(*middlewareConfig)

type middlewareConfig struct {
	bridgeOpts     []bridge.Option
	maxBodyBytes   int64
	maxBatchEvents int

	// dedup is resolved once, after every Option has been applied, by
	// resolveDeduplicator. dedupSet distinguishes an explicit
	// WithDeduplicator call -- including WithDeduplicator(nil), which
	// disables deduplication -- from the unset default, which builds a
	// bounded in-memory store from dedupTTL/dedupCapacity.
	dedup         Deduplicator
	dedupSet      bool
	dedupTTL      time.Duration
	dedupCapacity int
}

func newMiddlewareConfig() *middlewareConfig {
	return &middlewareConfig{
		maxBodyBytes:   DefaultMaxBodyBytes,
		maxBatchEvents: DefaultMaxBatchEvents,
		dedupTTL:       DefaultDeduplicationTTL,
		dedupCapacity:  DefaultDeduplicationCapacity,
	}
}

// WithBridgeOptions passes options to the underlying bridge functions.
func WithBridgeOptions(opts ...bridge.Option) Option {
	return func(c *middlewareConfig) { c.bridgeOpts = opts }
}

// WithMaxBodyBytes overrides CloudEventInterceptor's default maximum request
// body size (DefaultMaxBodyBytes), applied to both single structured
// CloudEvent and CloudEvents batch requests before any parsing occurs.
// Non-positive values are ignored and the current limit is kept.
func WithMaxBodyBytes(n int64) Option {
	return func(c *middlewareConfig) {
		if n > 0 {
			c.maxBodyBytes = n
		}
	}
}

// CloudEventInterceptor returns HTTP middleware that intercepts incoming
// CloudEvents — a single structured event
// (Content-Type: application/cloudevents+json), a binary-mode event
// (ce-specversion/ce-id/ce-type/ce-source headers, independent of
// Content-Type; CE-015, spec § 9.3, see binary.go), or a structured batch
// (Content-Type: application/cloudevents-batch+json, spec § 10) — converts
// them to OJS enqueue requests, and forwards them to the next handler as
// standard OJS JSON requests.
//
// Non-CloudEvent requests pass through unmodified. All content types read a
// bounded request body (WithMaxBodyBytes, default DefaultMaxBodyBytes)
// before any parsing, so an unauthenticated caller cannot force unbounded
// buffering. A valid single CloudEvent (structured or binary) excluded by a
// bridge.WithFilter or bridge.WithAllowedTypes option is acknowledged with
// 204 No Content and is not forwarded to the downstream enqueue handler.
//
// A valid, non-excluded CloudEvent whose (source, id) pair has already been
// committed by the configured Deduplicator (CE-012, spec § 8.4) is likewise
// not forwarded: a single event is acknowledged with 204 No Content and
// HeaderDuplicateEvent set, and a batch element is skipped and reported via
// HeaderBatchDuplicateCount/HeaderBatchDuplicates. An occurrence reserved by
// another request is not acknowledged as processed: a single request receives
// retryable JSON 503 with Retry-After and a batch records an in-flight
// failure.
func CloudEventInterceptor(opts ...Option) func(http.Handler) http.Handler {
	cfg := newMiddlewareConfig()
	for _, o := range opts {
		o(cfg)
	}
	cfg.dedup = resolveDeduplicator(cfg)

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case isStructuredCloudEventContentType(r.Header.Get("Content-Type")):
				serveSingleCloudEvent(w, r, next, cfg, adaptCloudEventRequest)
			case isStructuredCloudEventBatchContentType(r.Header.Get("Content-Type")):
				serveCloudEventBatch(w, r, next, cfg)
			case isBinaryCloudEventRequest(r.Header):
				serveSingleCloudEvent(w, r, next, cfg, adaptBinaryCloudEventRequest)
			default:
				next.ServeHTTP(w, r)
			}
		})
	}
}

// cloudEventAdaptationOutcome classifies why adaptCloudEventRequest/
// adaptParsedCloudEvent did or did not rewrite the request for forwarding,
// beyond a plain success/failure, so serveSingleCloudEvent can choose the
// correct response and resolve deduplication correctly.
type cloudEventAdaptationOutcome int

const (
	// outcomeForwarded means the request body/headers were rewritten and
	// the request should be forwarded to the downstream enqueue handler.
	outcomeForwarded cloudEventAdaptationOutcome = iota
	// outcomeFiltered means a structurally valid CloudEvent was excluded by
	// bridge.WithFilter/WithAllowedTypes and must not be forwarded.
	outcomeFiltered
	// outcomeDuplicate means a structurally valid, non-excluded CloudEvent's
	// (source, id) pair was already committed by the configured Deduplicator
	// (CE-012) and may be acknowledged as already processed. An active
	// reservation is instead a retryable interceptor failure.
	outcomeDuplicate
)

// cloudEventAdaptation is the result of successfully parsing a CloudEvent
// (from a structured-mode body or reconstructed binary-mode headers) and
// running it through the shared filter/dedup/conversion pipeline.
type cloudEventAdaptation struct {
	outcome cloudEventAdaptationOutcome
	// dedupKey and reserved are populated only when outcome ==
	// outcomeForwarded and deduplication is enabled: the caller owns
	// dedupKey and MUST resolve it with exactly one of
	// Deduplicator.Commit/Deduplicator.Release once the downstream outcome
	// is known.
	dedupKey DeduplicationKey
	reserved bool
}

// cloudEventAdapter parses an inbound request into a CloudEvent and runs it
// through the shared filter/dedup/conversion pipeline (adaptParsedCloudEvent),
// rewriting the request for forwarding on outcomeForwarded.
// adaptCloudEventRequest (structured mode) and adaptBinaryCloudEventRequest
// (CE-015 binary mode; see binary.go) are its two implementations.
type cloudEventAdapter func(http.ResponseWriter, *http.Request, *middlewareConfig) (cloudEventAdaptation, *interceptorFailure)

// serveSingleCloudEvent handles a single CloudEvent request -- structured or
// binary mode, according to adapt -- convert-then-forward, with the
// downstream success response transformed back into a lifecycle CloudEvent
// when possible. Both content-type-driven paths share this exact
// dedup-resolution, response-capture, and rendering logic; only how the
// inbound CloudEvent is initially parsed differs between adapt
// implementations.
func serveSingleCloudEvent(w http.ResponseWriter, r *http.Request, next http.Handler, cfg *middlewareConfig, adapt cloudEventAdapter) {
	adaptation, failure := adapt(w, r, cfg)
	if failure != nil {
		_ = writeInterceptorFailure(w, failure)
		return
	}
	switch adaptation.outcome {
	case outcomeFiltered:
		w.WriteHeader(http.StatusNoContent)
		return
	case outcomeDuplicate:
		w.Header().Set(HeaderDuplicateEvent, "true")
		w.WriteHeader(http.StatusNoContent)
		return
	case outcomeForwarded:
		// Handled below: fall out of the switch and continue forwarding.
	}

	resolved := !adaptation.reserved
	if adaptation.reserved {
		defer func() {
			if !resolved {
				cfg.dedup.Release(adaptation.dedupKey)
			}
		}()
	}

	recorder := newResponseRecorder(w)
	next.ServeHTTP(recorder, r)
	if recorder.isPassthrough() {
		// The underlying writer already owns the response, so no buffered
		// transformation may be rendered on top of it. Resolve the CE-012
		// reservation from what was observed before the takeover: commit
		// only when a final 2xx status was seen ahead of a plain Flush, and
		// otherwise let the deferred Release run -- for a non-2xx status, no
		// observed status, or a protocol takeover (101 Switching Protocols /
		// Hijack), whose true outcome this middleware cannot confirm and
		// must never permanently suppress a legitimate retry for.
		if adaptation.reserved {
			statusObserved, statusCode, protocolTakeover := recorder.passthroughOutcome()
			if statusObserved && !protocolTakeover && isSuccessfulEnqueueStatus(statusCode) {
				cfg.dedup.Commit(adaptation.dedupKey)
				resolved = true
			}
		}
		return
	}

	response := recorder.response()
	if adaptation.reserved && isSuccessfulEnqueueStatus(response.statusCode) {
		cfg.dedup.Commit(adaptation.dedupKey)
		resolved = true
	}

	if err := renderCloudEventResponse(w, response, cfg.bridgeOpts, json.Marshal); err != nil {
		return
	}
}

// isStructuredCloudEventContentType reports whether the given Content-Type
// header value identifies a structured-mode CloudEvent
// (application/cloudevents+json), matched case-insensitively and tolerant of
// media type parameters (e.g. "; charset=utf-8"). Malformed or non-CloudEvent
// media types are rejected so the request passes through unmodified.
func isStructuredCloudEventContentType(headerValue string) bool {
	mediaType, _, err := mime.ParseMediaType(headerValue)
	if err != nil {
		return false
	}
	// mime.ParseMediaType already normalizes to lowercase, but EqualFold
	// keeps the comparison explicitly case-insensitive regardless of that
	// implementation detail.
	return strings.EqualFold(mediaType, contentTypeCE)
}

type interceptorFailure struct {
	message           string
	statusCode        int
	retryAfterSeconds int
}

// deduplicatorAtCapacityMessage is the bounded, fixed error body returned
// when a bounded Deduplicator refuses a reservation because it is full of
// unexpired committed keys (CE-012). It carries no attacker-influenced text.
const deduplicatorAtCapacityMessage = "deduplication store at capacity; retry later"

const deduplicatorInFlightMessage = "event is already being processed; retry later"

const deduplicationRetryAfterSeconds = 1

// errDeduplicatorAtCapacity builds the retryable 503 failure the single and
// batch CloudEvent paths return when a Deduplicator reports ReserveAtCapacity,
// so a duplicate is never enqueued without idempotency protection.
func errDeduplicatorAtCapacity() *interceptorFailure {
	return &interceptorFailure{
		message:           deduplicatorAtCapacityMessage,
		statusCode:        http.StatusServiceUnavailable,
		retryAfterSeconds: deduplicationRetryAfterSeconds,
	}
}

func errDeduplicatorInFlight() *interceptorFailure {
	return &interceptorFailure{
		message:           deduplicatorInFlightMessage,
		statusCode:        http.StatusServiceUnavailable,
		retryAfterSeconds: deduplicationRetryAfterSeconds,
	}
}

// readBoundedBody reads at most maxBytes from r.Body using
// http.MaxBytesReader, so an unauthenticated caller can never force this
// middleware to buffer an unbounded request body in memory. Exactly
// maxBytes is accepted; the (maxBytes+1)th byte triggers a 413 failure. Any
// other read error is reported as a 400. The body is always closed.
func readBoundedBody(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, *interceptorFailure) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	body, err := io.ReadAll(r.Body)
	_ = r.Body.Close()
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			return nil, &interceptorFailure{
				message:    fmt.Sprintf("request body exceeds maximum size of %d bytes", maxBytes),
				statusCode: http.StatusRequestEntityTooLarge,
			}
		}
		return nil, &interceptorFailure{
			message:    "failed to read request body",
			statusCode: http.StatusBadRequest,
		}
	}
	return body, nil
}

// adaptCloudEventRequest handles a single structured-mode (Content-Type:
// application/cloudevents+json) request: it parses the JSON body into a
// cloudevents.Event, then delegates to the shared filter/dedup/conversion
// pipeline in adaptParsedCloudEvent.
func adaptCloudEventRequest(w http.ResponseWriter, r *http.Request, cfg *middlewareConfig) (cloudEventAdaptation, *interceptorFailure) {
	body, failure := readBoundedBody(w, r, cfg.maxBodyBytes)
	if failure != nil {
		return cloudEventAdaptation{}, failure
	}

	var ce cloudevents.Event
	if err := json.Unmarshal(body, &ce); err != nil {
		return cloudEventAdaptation{}, &interceptorFailure{
			message:    "invalid CloudEvent",
			statusCode: http.StatusBadRequest,
		}
	}

	return adaptParsedCloudEvent(r, ce, cfg)
}

// adaptParsedCloudEvent applies the shared filter/dedup/conversion/rewrite
// pipeline to an already-parsed CloudEvent, regardless of whether it arrived
// as a structured-mode JSON body (adaptCloudEventRequest) or was
// reconstructed from ce-* binary-mode headers and a raw body
// (adaptBinaryCloudEventRequest; see binary.go). On outcomeForwarded, it
// rewrites r.Body/r.Header in place exactly like the structured path always
// has.
func adaptParsedCloudEvent(r *http.Request, ce cloudevents.Event, cfg *middlewareConfig) (cloudEventAdaptation, *interceptorFailure) {
	if err := ce.Validate(); err != nil {
		return cloudEventAdaptation{}, &interceptorFailure{
			message:    "invalid CloudEvent: " + err.Error(),
			statusCode: http.StatusBadRequest,
		}
	}

	requests, err := bridge.FilterCloudEvents([]cloudevents.Event{ce}, cfg.bridgeOpts...)
	if err != nil {
		var conversionError *bridge.CloudEventConversionError
		if errors.As(err, &conversionError) {
			err = conversionError.Err
		}
		return cloudEventAdaptation{}, &interceptorFailure{
			message:    err.Error(),
			statusCode: http.StatusBadRequest,
		}
	}
	if len(requests) == 0 {
		return cloudEventAdaptation{outcome: outcomeFiltered}, nil
	}
	req := requests[0]

	key := DeduplicationKey{Source: ce.Source(), ID: ce.ID()}
	reserved := false
	if cfg.dedup != nil {
		switch cfg.dedup.Reserve(key) {
		case ReserveAcquired:
			reserved = true
		case ReserveDuplicate:
			return cloudEventAdaptation{outcome: outcomeDuplicate}, nil
		case ReserveInFlight:
			return cloudEventAdaptation{}, errDeduplicatorInFlight()
		case ReserveAtCapacity:
			// The deduplication store is full of unexpired committed keys
			// and refuses to evict one (CE-012). Rather than enqueue without
			// idempotency protection, reject with a bounded, retryable 503
			// and forward nothing downstream.
			return cloudEventAdaptation{}, errDeduplicatorAtCapacity()
		}
	}

	ojsBody, err := json.Marshal(toOJSHTTPEnqueueRequest(req))
	if err != nil {
		if reserved {
			cfg.dedup.Release(key)
		}
		return cloudEventAdaptation{}, &interceptorFailure{
			message:    "failed to marshal OJS request",
			statusCode: http.StatusInternalServerError,
		}
	}

	r.Body = io.NopCloser(bytes.NewReader(ojsBody))
	r.ContentLength = int64(len(ojsBody))
	rewriteRequestTransportMetadata(r)
	return cloudEventAdaptation{outcome: outcomeForwarded, dedupKey: key, reserved: reserved}, nil
}

// rewriteRequestTransportMetadata removes every transport artifact consumed
// while converting a CloudEvent into an OJS request. In particular, ce-*
// context and extension headers must not survive the conversion: a nested
// interceptor would otherwise detect the already-rewritten request as a new
// binary-mode CloudEvent and either convert it twice or suppress it as a
// duplicate. Structured requests are cleaned too because senders may attach
// stray binary-mode headers alongside the structured envelope.
func rewriteRequestTransportMetadata(r *http.Request) {
	removeCloudEventTransportHeaders(r.Header, r.Trailer)
	removeRepresentationMetadata(r.Header, r.Trailer, rewrittenRequestRepresentationHeaders)
	r.Header.Set("Content-Type", contentTypeJSON)
}

func removeCloudEventTransportHeaders(header, trailer http.Header) {
	removeCloudEventHeaders(header)
	removeCloudEventHeaders(trailer)

	var retainedTrailers []string
	for _, declaration := range header.Values("Trailer") {
		for _, name := range strings.Split(declaration, ",") {
			name = strings.TrimSpace(name)
			if name != "" && !isCloudEventHeaderName(name) {
				retainedTrailers = append(retainedTrailers, name)
			}
		}
	}
	header.Del("Trailer")
	if len(retainedTrailers) > 0 {
		header.Set("Trailer", strings.Join(retainedTrailers, ", "))
	}
}

func removeCloudEventHeaders(header http.Header) {
	for name := range header {
		if isCloudEventHeaderName(name) {
			delete(header, name)
		}
	}
}

func isCloudEventHeaderName(name string) bool {
	return len(name) > len(binaryHeaderPrefix) &&
		strings.EqualFold(name[:len(binaryHeaderPrefix)], binaryHeaderPrefix)
}

type capturedResponse struct {
	header         http.Header
	trailer        http.Header
	statusCode     int
	statusObserved bool
	body           []byte
}

type jsonMarshalFunc func(any) ([]byte, error)

func renderCloudEventResponse(
	w http.ResponseWriter,
	response capturedResponse,
	bridgeOpts []bridge.Option,
	marshal jsonMarshalFunc,
) error {
	body, transformed := transformCloudEventResponse(response, bridgeOpts, marshal)
	header := response.header
	trailer := response.trailer
	if transformed {
		header = response.header.Clone()
		trailer = response.trailer.Clone()
		header.Set("Content-Type", contentTypeCE)
		if header.Get("Content-Length") != "" {
			header.Set("Content-Length", strconv.Itoa(len(body)))
		}
		removeTransformedRepresentationMetadata(header, trailer)
	}
	return writeCapturedResponse(w, header, trailer, response.statusCode, body)
}

// transformCloudEventResponse rebuilds a successful downstream JSON response
// as a CloudEvent, built through bridge.EventToCloudEvent so that its source
// and type follow the interceptor's configured bridge options exactly like
// any other outbound event — never derived from the inbound request's
// producer. Available and scheduled jobs are projected into their
// state-specific event schemas only when required fields and authoritative
// timestamps are present and consistent. The complete downstream response is
// retained for correlation. On unsupported or invalid data, the original
// response is left untouched.
//
// Only 201 Created is transformed: it is the sole enqueue response that
// represents a genuine "job.enqueued"/"job.scheduled" occurrence. A 200 OK
// enqueue response signals that no job was actually created — e.g. the OJS
// unique-jobs "ignore" conflict strategy returns 200 (not 201) specifically
// to distinguish a deduplicated no-op from a new occurrence (spec §
// ojs-unique-jobs.md 5.4) — so it must never be projected into a lifecycle
// CloudEvent and is passed through unchanged.
func transformCloudEventResponse(
	response capturedResponse,
	bridgeOpts []bridge.Option,
	marshal jsonMarshalFunc,
) ([]byte, bool) {
	if response.statusCode != http.StatusCreated {
		return response.body, false
	}

	var jobResponse map[string]any
	if err := decodeJSONMapUseNumber(response.body, &jobResponse); err != nil {
		return response.body, false
	}

	evt, ok := responseJobLifecycleEvent(jobResponse)
	if !ok {
		return response.body, false
	}

	// This middleware is the producer of the response occurrence, so it
	// creates one UUID at the origin and passes it explicitly. Middleware
	// instances are long-lived; a caller's scalar WithEventID must never be
	// reused across responses.
	eventID, err := newOccurrenceID()
	if err != nil {
		return response.body, false
	}
	outboundOpts := append([]bridge.Option(nil), bridgeOpts...)
	outboundOpts = append(outboundOpts, bridge.WithEventID(eventID))
	responseCE, err := bridge.EventToCloudEvent(evt, outboundOpts...)
	if err != nil {
		return response.body, false
	}
	if err := responseCE.Validate(); err != nil {
		return response.body, false
	}
	if responseCE.Time().IsZero() || !validProjectedResponseData(evt) {
		return response.body, false
	}

	body, err := marshal(responseCE)
	if err != nil {
		return response.body, false
	}
	return body, true
}

func removeTransformedRepresentationMetadata(header, trailer http.Header) {
	removeRepresentationMetadata(header, trailer, transformedRepresentationHeaders)
}

func removeRepresentationMetadata(header, trailer http.Header, names []string) {
	removed := make(map[string]struct{}, len(names))
	for _, name := range names {
		canonical := textproto.CanonicalMIMEHeaderKey(name)
		removed[canonical] = struct{}{}
		header.Del(canonical)
		trailer.Del(canonical)
	}

	var retainedTrailers []string
	for _, declaration := range header.Values("Trailer") {
		for _, name := range strings.Split(declaration, ",") {
			canonical := textproto.CanonicalMIMEHeaderKey(strings.TrimSpace(name))
			if canonical == "" {
				continue
			}
			if _, stale := removed[canonical]; !stale {
				retainedTrailers = append(retainedTrailers, canonical)
			}
		}
	}
	header.Del("Trailer")
	if len(retainedTrailers) > 0 {
		header.Set("Trailer", strings.Join(retainedTrailers, ", "))
	}
}

func responseJobLifecycleEvent(response map[string]any) (ojs.Event, bool) {
	job := response
	if nested, exists := response["job"]; exists {
		var valid bool
		job, valid = nested.(map[string]any)
		if !valid {
			return ojs.Event{}, false
		}
	}

	subject, valid := nonEmptyString(job["id"])
	if !valid {
		return ojs.Event{}, false
	}
	jobType, valid := nonEmptyString(job["type"])
	if !valid {
		return ojs.Event{}, false
	}
	queue, valid := nonEmptyString(job["queue"])
	if !valid {
		return ojs.Event{}, false
	}
	state, valid := nonEmptyString(job["state"])
	if !valid {
		return ojs.Event{}, false
	}

	data := map[string]any{
		"job_type":                      jobType,
		"queue":                         queue,
		enqueueResponseCorrelationField: response,
	}

	var eventType string
	var eventTime time.Time
	switch state {
	case string(ojs.JobStateAvailable):
		availableTime, valid := availableResponseEventTime(job)
		if !valid {
			return ojs.Event{}, false
		}
		eventType = jobEnqueuedEventName
		eventTime = availableTime

		if rawPriority, exists := job["priority"]; exists {
			priority, valid := validJSONInteger(rawPriority)
			if !valid {
				return ojs.Event{}, false
			}
			data["priority"] = priority
		}
		scheduledTime, scheduledAt, present, valid := responseTimestamp(job, "scheduled_at")
		if !valid {
			return ojs.Event{}, false
		}
		if present {
			if availableTime.Before(scheduledTime) {
				return ojs.Event{}, false
			}
			data["scheduled_at"] = scheduledAt
		}

	case string(ojs.JobStateScheduled):
		createdAt, _, present, valid := responseTimestamp(job, "created_at")
		if !present || !valid {
			return ojs.Event{}, false
		}
		scheduledTime, scheduledAt, present, valid := responseTimestamp(job, "scheduled_at")
		if !present || !valid || !scheduledTime.After(createdAt) {
			return ojs.Event{}, false
		}
		eventType = jobScheduledEventName
		eventTime = createdAt
		data["scheduled_at"] = scheduledAt

	default:
		return ojs.Event{}, false
	}

	event := ojs.Event{
		Type:    eventType,
		Subject: subject,
		Time:    eventTime.UTC(),
		Data:    data,
	}
	if !validProjectedResponseData(event) {
		return ojs.Event{}, false
	}
	return event, true
}

func nonEmptyString(value any) (string, bool) {
	text, ok := value.(string)
	return text, ok && text != ""
}

func validJSONInteger(value any) (json.Number, bool) {
	number, ok := value.(json.Number)
	if !ok {
		return "", false
	}
	if strings.ContainsAny(number.String(), ".eE") {
		return "", false
	}
	if _, ok := new(big.Int).SetString(number.String(), 10); !ok {
		return "", false
	}
	return number, true
}

func availableResponseEventTime(job map[string]any) (time.Time, bool) {
	enqueuedAt, _, enqueuedPresent, enqueuedValid := responseTimestamp(job, "enqueued_at")
	if !enqueuedPresent || !enqueuedValid {
		return time.Time{}, false
	}
	createdAt, _, createdPresent, createdValid := responseTimestamp(job, "created_at")
	if createdPresent && !createdValid {
		return time.Time{}, false
	}
	if createdPresent && enqueuedAt.Before(createdAt) {
		return time.Time{}, false
	}
	return enqueuedAt, true
}

func responseTimestamp(job map[string]any, field string) (time.Time, string, bool, bool) {
	value, present := job[field]
	if !present {
		return time.Time{}, "", false, true
	}
	timestamp, valid := nonEmptyString(value)
	if !valid {
		return time.Time{}, "", true, false
	}
	parsed, err := time.Parse(time.RFC3339Nano, timestamp)
	if err != nil || parsed.IsZero() {
		return time.Time{}, "", true, false
	}
	return parsed.UTC(), timestamp, true, true
}

func validProjectedResponseData(event ojs.Event) bool {
	if event.Time.IsZero() || event.Type == "" {
		return false
	}
	data := event.Data
	if data == nil {
		return false
	}
	if _, ok := nonEmptyString(data["job_type"]); !ok {
		return false
	}
	if _, ok := nonEmptyString(data["queue"]); !ok {
		return false
	}
	if event.Type == jobScheduledEventName {
		if _, ok := nonEmptyString(data["scheduled_at"]); !ok {
			return false
		}
	}
	return event.Type == jobEnqueuedEventName || event.Type == jobScheduledEventName
}

func decodeJSONMapUseNumber(data []byte, destination *map[string]any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(destination); err != nil {
		return err
	}

	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return fmt.Errorf("multiple JSON values")
		}
		return err
	}
	return nil
}

func writeCapturedResponse(
	w http.ResponseWriter,
	header http.Header,
	trailer http.Header,
	statusCode int,
	body []byte,
) error {
	replaceHeader(w.Header(), header)
	w.WriteHeader(statusCode)
	written, err := w.Write(body)
	writeTrailer(w.Header(), header, trailer)
	if err != nil {
		return err
	}
	if written != len(body) {
		return io.ErrShortWrite
	}
	return nil
}

func replaceHeader(destination, source http.Header) {
	clear(destination)
	for key, values := range source {
		destination[key] = append([]string(nil), values...)
	}
}

func writeTrailer(destination, committedHeader, trailer http.Header) {
	declared := declaredTrailerNames(committedHeader)
	for key, values := range trailer {
		destinationKey := http.TrailerPrefix + key
		if _, ok := declared[textproto.CanonicalMIMEHeaderKey(key)]; ok {
			destinationKey = key
		}
		destination[destinationKey] = append([]string(nil), values...)
	}
}

func declaredTrailerNames(header http.Header) map[string]struct{} {
	names := make(map[string]struct{})
	for _, declaration := range header.Values("Trailer") {
		for _, name := range strings.Split(declaration, ",") {
			name = textproto.CanonicalMIMEHeaderKey(strings.TrimSpace(name))
			if name != "" {
				names[name] = struct{}{}
			}
		}
	}
	return names
}
