// Package middleware provides HTTP middleware for CloudEvents ↔ OJS interoperability.
package middleware

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"sort"
	"strings"

	cloudevents "github.com/cloudevents/sdk-go/v2/event"
	"github.com/openjobspec/ojs-cloudevents-bridge/bridge"
)

const (
	// contentTypeCEBatch is the CloudEvents batched structured content mode
	// (spec § 9.2/§ 10): a JSON array of individual CloudEvent objects.
	contentTypeCEBatch = "application/cloudevents-batch+json"

	// DefaultMaxBatchEvents is the default maximum number of CloudEvents
	// accepted in a single application/cloudevents-batch+json request body
	// (spec § 10.2: "default maximum batch size SHOULD be 100 events or 1
	// MiB, whichever is reached first"). The body-size half of that limit is
	// DefaultMaxBodyBytes/WithMaxBodyBytes.
	DefaultMaxBatchEvents = 100

	// HeaderBatchFailureCount reports, on a forwarded partially-successful
	// batch response, how many CloudEvents in the request could not be
	// converted to OJS enqueue requests. It is only set when at least one
	// event converted and at least one did not; a fully successful or fully
	// failed batch never sets it (a fully failed batch is rejected outright
	// with a JSON error body instead of being forwarded).
	HeaderBatchFailureCount = "X-OJS-Batch-Failure-Count"

	// HeaderBatchFailures carries base64-standard-encoded, compact JSON
	// describing each CloudEvent that failed conversion within a forwarded
	// batch: normally a JSON array of {"index":,"kind":,"type":,"error":}
	// objects in ascending original-batch-index order. The value is
	// base64-encoded so failure detail containing arbitrary upstream text
	// cannot corrupt HTTP framing or the downstream JSON body. Oversized
	// details are replaced by bounded {"index":,"kind":} summaries and
	// HeaderBatchFailuresTruncated is set. See AUDIT.md for the rationale.
	HeaderBatchFailures = "X-OJS-Batch-Failures"

	// HeaderBatchFailuresTruncated is set to "true" when the full batch
	// failure details would exceed maxBatchFailureHeaderBytes. In that case
	// HeaderBatchFailures contains bounded per-index failure categories
	// rather than attacker-controlled type/error text.
	HeaderBatchFailuresTruncated = "X-OJS-Batch-Failures-Truncated"

	// maxBatchFailureHeaderBytes keeps one response header below common HTTP
	// server/proxy single-field limits. It is deliberately not configurable:
	// request-limit options must never permit unbounded response metadata.
	maxBatchFailureHeaderBytes = 6 << 10
)

const (
	// HeaderBatchDuplicateCount reports, on an acknowledged or forwarded
	// batch response, how many CloudEvents in the request were skipped
	// because their (source, id) pair had already been committed by the
	// configured Deduplicator (CE-012, spec § 8.4). Active reservations are
	// retryable in-flight failures instead. This header is set whenever at
	// least one committed duplicate was found, independent of
	// HeaderBatchFailureCount.
	HeaderBatchDuplicateCount = "X-OJS-Batch-Duplicate-Count"

	// HeaderBatchDuplicates carries base64-standard-encoded, compact JSON
	// describing each skipped duplicate batch element: normally a JSON
	// array of {"index":,"id":,"source":} objects in ascending
	// original-batch-index order. As with HeaderBatchFailures, the value is
	// base64-encoded so arbitrary CloudEvent id/source text can never
	// corrupt HTTP framing, and is capped at maxBatchFailureHeaderBytes.
	HeaderBatchDuplicates = "X-OJS-Batch-Duplicates"

	// HeaderBatchDuplicatesTruncated is set to "true" when full duplicate
	// detail would exceed maxBatchFailureHeaderBytes; HeaderBatchDuplicates
	// then contains bounded {"index":} summaries only, while
	// HeaderBatchDuplicateCount still reports the aggregate total.
	HeaderBatchDuplicatesTruncated = "X-OJS-Batch-Duplicates-Truncated"
)

// WithMaxBatchEvents overrides CloudEventInterceptor's default maximum
// number of events accepted in a single application/cloudevents-batch+json
// request (DefaultMaxBatchEvents). Non-positive values are ignored and the
// current limit is kept.
func WithMaxBatchEvents(n int) Option {
	return func(c *middlewareConfig) {
		if n > 0 {
			c.maxBatchEvents = n
		}
	}
}

// isStructuredCloudEventBatchContentType reports whether headerValue
// identifies a CloudEvents batch structured-mode request
// (application/cloudevents-batch+json), matched with the same
// parameter-tolerant, case-insensitive rules as a single structured
// CloudEvent (isStructuredCloudEventContentType).
func isStructuredCloudEventBatchContentType(headerValue string) bool {
	mediaType, _, err := mime.ParseMediaType(headerValue)
	if err != nil {
		return false
	}
	return strings.EqualFold(mediaType, contentTypeCEBatch)
}

// batchEventFailure describes one CloudEvent within a batch request that
// could not be converted to an OJS enqueue request. Index is the event's
// position in the original request array (not the position among only the
// events that parsed successfully), so a caller can always correlate it back
// to what it sent.
type batchEventFailure struct {
	Index int    `json:"index"`
	Kind  string `json:"kind"`
	Type  string `json:"type,omitempty"`
	Error string `json:"error"`
}

type batchFailureSummary struct {
	Index int    `json:"index"`
	Kind  string `json:"kind"`
}

// batchDuplicate describes one batch element skipped because its
// (CloudEvent source, id) pair was already committed by the configured
// Deduplicator (CE-012, spec § 8.4). An active reservation is represented by
// a batchEventFailure with kind "in_flight" instead. Like batchEventFailure,
// Index is the position in the original request array.
type batchDuplicate struct {
	Index  int    `json:"index"`
	ID     string `json:"id"`
	Source string `json:"source"`
}

type batchDuplicateSummary struct {
	Index int `json:"index"`
}

// batchEnqueueRequest is the OJS batch enqueue request shape expected by the
// downstream batch endpoint (POST .../jobs/batch).
type batchEnqueueRequest struct {
	Jobs []ojsHTTPEnqueueRequest `json:"jobs"`
}

type batchAdaptation struct {
	filtered     bool
	reservations []DeduplicationKey
}

// serveCloudEventBatch handles a structured CloudEvents batch request
// (application/cloudevents-batch+json): every event is validated, filtered,
// converted, and then deduplicated (CE-012, spec § 8.4) independently;
// valid reserved conversions are rewritten into the existing OJS batch
// enqueue shape and forwarded, and the downstream batch response is passed
// straight through
// unchanged (spec § 10.3 / CE-016/CE-017: batch responses are never
// projected into a single lifecycle CloudEvent). A duplicate element is
// skipped like a type-filtered one and reported via
// HeaderBatchDuplicateCount/HeaderBatchDuplicates, independent of the
// HeaderBatchFailureCount/HeaderBatchFailures used for parse/conversion
// failures.
func serveCloudEventBatch(w http.ResponseWriter, r *http.Request, next http.Handler, cfg *middlewareConfig) {
	adaptation, failure := adaptCloudEventBatchRequest(w, r, cfg)
	if failure != nil {
		_ = writeInterceptorFailure(w, failure)
		return
	}
	if adaptation.filtered {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	if len(adaptation.reservations) == 0 {
		next.ServeHTTP(w, r)
		return
	}

	resolved := false
	defer func() {
		if !resolved {
			releaseBatchReservations(cfg.dedup, adaptation.reservations)
		}
	}()

	observer := newBatchResponseObserver(w)
	next.ServeHTTP(observer, r)
	if observer.successful() {
		commitBatchReservations(cfg.dedup, adaptation.reservations)
	} else {
		releaseBatchReservations(cfg.dedup, adaptation.reservations)
	}
	resolved = true
}

// adaptCloudEventBatchRequest reads and bounds a CloudEvents batch request
// body, converts every event independently through bridge.FilterCloudEvents,
// excludes CE-012 duplicates only after successful conversion, and rewrites
// the request body/headers into the OJS batch enqueue shape. An empty batch
// (spec § 10) is a benign no-op reported as filtered=true (204). A non-empty
// batch that mixes specversions is rejected with a bounded JSON 400 before
// any conversion. It returns filtered=true when the batch is empty or every
// valid event was silently excluded -- by type filtering or deduplication --
// and no element failed parsing or conversion. An element currently reserved
// by another request is recorded as an in-flight failure, not acknowledged as
// a processed duplicate. If it is the only otherwise-convertible work, the
// batch receives a retryable 503. Reservations for jobs that will be
// forwarded are returned to serveCloudEventBatch, which commits them only
// after a final successful downstream status and otherwise releases them so
// the batch can be retried.
func adaptCloudEventBatchRequest(w http.ResponseWriter, r *http.Request, cfg *middlewareConfig) (batchAdaptation, *interceptorFailure) {
	body, failure := readBoundedBody(w, r, cfg.maxBodyBytes)
	if failure != nil {
		return batchAdaptation{}, failure
	}

	trimmedBody := bytes.TrimSpace(body)
	if len(trimmedBody) == 0 || trimmedBody[0] != '[' {
		return batchAdaptation{}, &interceptorFailure{
			message:    "invalid CloudEvents batch: body must be a JSON array of CloudEvents",
			statusCode: http.StatusBadRequest,
		}
	}
	var rawEvents []json.RawMessage
	if err := json.Unmarshal(trimmedBody, &rawEvents); err != nil {
		return batchAdaptation{}, &interceptorFailure{
			message:    "invalid CloudEvents batch: body must be a JSON array of CloudEvents: " + err.Error(),
			statusCode: http.StatusBadRequest,
		}
	}
	if len(rawEvents) == 0 {
		// An empty structured batch is a well-formed no-op (spec § 10):
		// there is nothing to enqueue, so acknowledge with 204 No Content
		// and never call downstream, exactly like an all-filtered batch
		// (CEB-040) rather than treating it as a caller error.
		return batchAdaptation{filtered: true}, nil
	}
	if len(rawEvents) > cfg.maxBatchEvents {
		return batchAdaptation{}, &interceptorFailure{
			message: fmt.Sprintf(
				"CloudEvents batch contains %d events, exceeding the maximum of %d",
				len(rawEvents), cfg.maxBatchEvents,
			),
			statusCode: http.StatusBadRequest,
		}
	}

	if batchHasMixedSpecVersions(rawEvents) {
		// All events in a non-empty batch must share one specversion before
		// conversion (spec § 10). A mixed-version batch is ambiguous and is
		// rejected outright with a bounded JSON 400, never partially
		// converted. The distinct versions are deliberately not echoed back:
		// they are attacker-controlled and must not inflate the response.
		return batchAdaptation{}, &interceptorFailure{
			message:    "CloudEvents batch mixes multiple specversions; all events in a batch must share one specversion",
			statusCode: http.StatusBadRequest,
		}
	}
	events, originalIndexOf, failures := parseBatchEvents(rawEvents)
	jobs, reservations, duplicates, conversionFailures, atCapacity := convertAndReserveBatchEvents(events, originalIndexOf, cfg)
	if atCapacity {
		// A bounded Deduplicator refused a reservation mid-batch (CE-012).
		// Abort the whole batch with a retryable 503 rather than forward a
		// subset without idempotency protection, releasing any reservations
		// already claimed for earlier elements.
		releaseBatchReservations(cfg.dedup, reservations)
		return batchAdaptation{}, errDeduplicatorAtCapacity()
	}
	failures = append(failures, conversionFailures...)
	sort.Slice(failures, func(i, j int) bool { return failures[i].Index < failures[j].Index })

	if len(jobs) == 0 {
		if len(failures) == 0 {
			// Every valid event was either type-filtered or a duplicate: a
			// silent, benign exclusion like an all-filtered batch
			// (CEB-040), not a caller error.
			if len(duplicates) > 0 {
				setBatchDuplicateHeaders(w, duplicates)
			}
			return batchAdaptation{filtered: true}, nil
		}
		if len(duplicates) > 0 {
			setBatchDuplicateHeaders(w, duplicates)
		}
		if batchHasFailureKind(failures, "in_flight") {
			// Preserve per-entry retry detail even when no event can advance
			// to the downstream batch endpoint, then make the aggregate
			// response explicitly retryable.
			setBatchFailureHeaders(w, failures)
			return batchAdaptation{}, &interceptorFailure{
				message:           aggregateBatchFailureMessage(len(rawEvents), failures),
				statusCode:        http.StatusServiceUnavailable,
				retryAfterSeconds: deduplicationRetryAfterSeconds,
			}
		}
		return batchAdaptation{}, &interceptorFailure{
			message:    aggregateBatchFailureMessage(len(rawEvents), failures),
			statusCode: http.StatusBadRequest,
		}
	}

	wireJobs := make([]ojsHTTPEnqueueRequest, 0, len(jobs))
	for _, job := range jobs {
		wireJobs = append(wireJobs, toOJSHTTPEnqueueRequest(job))
	}

	rewritten, err := json.Marshal(batchEnqueueRequest{Jobs: wireJobs})
	if err != nil {
		releaseBatchReservations(cfg.dedup, reservations)
		return batchAdaptation{}, &interceptorFailure{
			message:    "failed to marshal OJS batch request",
			statusCode: http.StatusInternalServerError,
		}
	}

	rewriteBatchRequest(r, rewritten)
	if len(failures) > 0 {
		setBatchFailureHeaders(w, failures)
	}
	if len(duplicates) > 0 {
		setBatchDuplicateHeaders(w, duplicates)
	}
	return batchAdaptation{reservations: reservations}, nil
}

// convertAndReserveBatchEvents applies the same ordering as the single-event
// path to each parsed batch element: validate, filter, convert, then reserve
// its CE-012 key. Invalid or filtered events therefore cannot be mislabeled
// as duplicates merely because their key is already committed or in flight.
// Successful conversions and reservations retain original batch order.
//
// atCapacity is returned true when a bounded Deduplicator refuses a
// reservation because it is full of unexpired committed keys (CE-012,
// ReserveAtCapacity). The whole batch is then aborted so it can be retried
// as a unit, rather than forwarding an arbitrary prefix without idempotency
// protection; reservations already made for earlier elements are returned
// for the caller to release.
func convertAndReserveBatchEvents(
	events []cloudevents.Event,
	originalIndexOf []int,
	cfg *middlewareConfig,
) (
	jobs []*bridge.EnqueueRequest,
	reservations []DeduplicationKey,
	duplicates []batchDuplicate,
	failures []batchEventFailure,
	atCapacity bool,
) {
	for i, ce := range events {
		converted, err := bridge.FilterCloudEvents([]cloudevents.Event{ce}, cfg.bridgeOpts...)
		if err != nil {
			failures = append(failures, batchConversionFailures(err, []int{originalIndexOf[i]})...)
			continue
		}
		if len(converted) == 0 {
			continue
		}

		key := DeduplicationKey{Source: ce.Source(), ID: ce.ID()}
		if cfg.dedup != nil {
			switch cfg.dedup.Reserve(key) {
			case ReserveDuplicate:
				duplicates = append(duplicates, batchDuplicate{
					Index:  originalIndexOf[i],
					ID:     key.ID,
					Source: key.Source,
				})
				continue
			case ReserveInFlight:
				failures = append(failures, batchEventFailure{
					Index: originalIndexOf[i],
					Kind:  "in_flight",
					Type:  ce.Type(),
					Error: deduplicatorInFlightMessage,
				})
				continue
			case ReserveAtCapacity:
				return jobs, reservations, duplicates, failures, true
			case ReserveAcquired:
				reservations = append(reservations, key)
			}
		}

		jobs = append(jobs, converted[0])
	}
	return jobs, reservations, duplicates, failures, false
}

func batchHasFailureKind(failures []batchEventFailure, kind string) bool {
	for _, failure := range failures {
		if failure.Kind == kind {
			return true
		}
	}
	return false
}

func commitBatchReservations(dedup Deduplicator, reservations []DeduplicationKey) {
	for _, key := range reservations {
		dedup.Commit(key)
	}
}

func releaseBatchReservations(dedup Deduplicator, reservations []DeduplicationKey) {
	for _, key := range reservations {
		dedup.Release(key)
	}
}

// batchResponseObservation forwards a batch response byte-for-byte while
// observing only its first final status. This preserves the batch
// pass-through contract while still allowing CE-012 reservations to commit
// on a final 2xx result and release on failure. A plain Flush still commits
// when the observed final status was 2xx (matching the single-event path),
// while 101 Switching Protocols and a successful Hijack are protocol
// takeovers with no trustworthy final status and therefore always release.
type batchResponseObservation interface {
	http.ResponseWriter
	successful() bool
}

type batchResponseObserver struct {
	underlying                      http.ResponseWriter
	statusCode                      int
	statusObservedBeforePassthrough bool
	passthrough                     bool
	protocolTakeover                bool
}

func newBatchResponseObserver(w http.ResponseWriter) batchResponseObservation {
	observer := &batchResponseObserver{underlying: w}
	_, flushes := w.(http.Flusher)
	_, flushErrors := w.(flushErrorer)
	_, hijacks := w.(http.Hijacker)

	switch {
	case flushes && flushErrors && hijacks:
		return &flushingFlushErrorHijackingBatchResponseObserver{batchResponseObserver: observer}
	case flushes && flushErrors:
		return &flushingFlushErrorBatchResponseObserver{batchResponseObserver: observer}
	case flushes && hijacks:
		return &flushingHijackingBatchResponseObserver{batchResponseObserver: observer}
	case flushErrors && hijacks:
		return &flushErrorHijackingBatchResponseObserver{batchResponseObserver: observer}
	case flushes:
		return &flushingBatchResponseObserver{batchResponseObserver: observer}
	case flushErrors:
		return &flushErrorBatchResponseObserver{batchResponseObserver: observer}
	case hijacks:
		return &hijackingBatchResponseObserver{batchResponseObserver: observer}
	default:
		return observer
	}
}

func (o *batchResponseObserver) Header() http.Header {
	return o.underlying.Header()
}

func (o *batchResponseObserver) Unwrap() http.ResponseWriter {
	return o.underlying
}

func (o *batchResponseObserver) WriteHeader(code int) {
	if o.statusCode == 0 && (code < 100 || code >= 200 || code == http.StatusSwitchingProtocols) {
		o.statusCode = code
		if !o.passthrough {
			o.statusObservedBeforePassthrough = true
		}
		if code == http.StatusSwitchingProtocols {
			o.protocolTakeover = true
			o.passthrough = true
		}
	}
	o.underlying.WriteHeader(code)
}

func (o *batchResponseObserver) Write(body []byte) (int, error) {
	if o.statusCode == 0 {
		o.statusCode = http.StatusOK
		if !o.passthrough {
			o.statusObservedBeforePassthrough = true
		}
	}
	return o.underlying.Write(body)
}

func (o *batchResponseObserver) successful() bool {
	if o.protocolTakeover {
		return false
	}
	if !o.passthrough && o.statusCode == 0 {
		// A normal handler return without Write or WriteHeader is an
		// implicit 200 success. Only synthesize that outcome while the
		// response remains non-passthrough: a bare Flush and protocol
		// takeover remain unobservable/retryable.
		return true
	}
	if !o.statusObservedBeforePassthrough {
		return false
	}
	return isSuccessfulEnqueueStatus(o.statusCode)
}

func (o *batchResponseObserver) flush() {
	if !o.passthrough {
		if o.statusCode == 0 {
			// Preserve net/http's client-facing implicit 200 while keeping
			// "no final status observed before Flush" distinct for CE-012
			// finalization.
			o.underlying.WriteHeader(http.StatusOK)
		}
		o.passthrough = true
	}
	o.underlying.(http.Flusher).Flush()
}

func (o *batchResponseObserver) flushError() error {
	flusher, ok := o.underlying.(flushErrorer)
	if !ok {
		return http.ErrNotSupported
	}
	if !o.passthrough {
		if o.statusCode == 0 {
			// Match Flush: expose the client's implicit 200 while retaining
			// the absence of a handler-observed final status for CE-012.
			o.underlying.WriteHeader(http.StatusOK)
		}
		o.passthrough = true
	}
	return flusher.FlushError()
}

func (o *batchResponseObserver) hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := o.underlying.(http.Hijacker).Hijack()
	if err == nil {
		o.passthrough = true
		o.protocolTakeover = true
	}
	return conn, rw, err
}

type flushingBatchResponseObserver struct {
	*batchResponseObserver
}

func (o *flushingBatchResponseObserver) Flush() {
	o.flush()
}

type flushErrorBatchResponseObserver struct {
	*batchResponseObserver
}

func (o *flushErrorBatchResponseObserver) FlushError() error {
	return o.flushError()
}

type hijackingBatchResponseObserver struct {
	*batchResponseObserver
}

func (o *hijackingBatchResponseObserver) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return o.hijack()
}

type flushingHijackingBatchResponseObserver struct {
	*batchResponseObserver
}

func (o *flushingHijackingBatchResponseObserver) Flush() {
	o.flush()
}

func (o *flushingHijackingBatchResponseObserver) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return o.hijack()
}

type flushingFlushErrorBatchResponseObserver struct {
	*batchResponseObserver
}

func (o *flushingFlushErrorBatchResponseObserver) Flush() {
	o.flush()
}

func (o *flushingFlushErrorBatchResponseObserver) FlushError() error {
	return o.flushError()
}

type flushErrorHijackingBatchResponseObserver struct {
	*batchResponseObserver
}

func (o *flushErrorHijackingBatchResponseObserver) FlushError() error {
	return o.flushError()
}

func (o *flushErrorHijackingBatchResponseObserver) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return o.hijack()
}

type flushingFlushErrorHijackingBatchResponseObserver struct {
	*batchResponseObserver
}

func (o *flushingFlushErrorHijackingBatchResponseObserver) Flush() {
	o.flush()
}

func (o *flushingFlushErrorHijackingBatchResponseObserver) FlushError() error {
	return o.flushError()
}

func (o *flushingFlushErrorHijackingBatchResponseObserver) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return o.hijack()
}

// batchHasMixedSpecVersions reports whether the raw batch elements declare
// more than one distinct string specversion. It runs before full CloudEvent
// parsing so an element that is malformed in some other field cannot bypass
// the batch-wide uniform-version rule. Elements that are not JSON objects or
// whose specversion is absent/non-string remain ordinary per-element parse
// failures; every valid string declaration still participates in the
// comparison.
func batchHasMixedSpecVersions(rawEvents []json.RawMessage) bool {
	var first string
	found := false
	for _, raw := range rawEvents {
		var attributes map[string]json.RawMessage
		if err := json.Unmarshal(raw, &attributes); err != nil {
			continue
		}
		rawVersion, ok := attributes["specversion"]
		if !ok {
			continue
		}
		var version string
		if err := json.Unmarshal(rawVersion, &version); err != nil {
			continue
		}
		if !found {
			first = version
			found = true
			continue
		}
		if version != first {
			return true
		}
	}
	return false
}

// parseBatchEvents unmarshals each raw batch element into its own
// cloudevents.Event independently, so a single malformed element can never
// abort parsing of the rest of the array (unlike unmarshaling directly into
// []cloudevents.Event, whose custom per-element decoding stops the whole
// slice on the first error). It returns the successfully parsed events, a
// parallel slice mapping each parsed event's position back to its original
// batch index, and structured failures for elements that did not parse.
func parseBatchEvents(rawEvents []json.RawMessage) (events []cloudevents.Event, originalIndexOf []int, failures []batchEventFailure) {
	for index, raw := range rawEvents {
		var ce cloudevents.Event
		if err := json.Unmarshal(raw, &ce); err != nil {
			failures = append(failures, batchEventFailure{
				Index: index,
				Kind:  "invalid_json",
				Error: "invalid CloudEvent JSON: " + err.Error(),
			})
			continue
		}
		events = append(events, ce)
		originalIndexOf = append(originalIndexOf, index)
	}
	return events, originalIndexOf, failures
}

// unwrapMultiError is implemented by the error returned by errors.Join.
type unwrapMultiError interface {
	Unwrap() []error
}

// batchConversionFailures extracts structured per-event failures from the
// aggregate error returned by bridge.FilterCloudEvents, translating each
// *bridge.CloudEventConversionError's index (relative to the slice actually
// passed to FilterCloudEvents) back to the original batch index via
// originalIndexOf.
func batchConversionFailures(err error, originalIndexOf []int) []batchEventFailure {
	if err == nil {
		return nil
	}
	joined, ok := err.(unwrapMultiError)
	if !ok {
		return nil
	}

	var failures []batchEventFailure
	for _, sub := range joined.Unwrap() {
		var convErr *bridge.CloudEventConversionError
		if !errors.As(sub, &convErr) {
			continue
		}
		index := convErr.Index
		if convErr.Index >= 0 && convErr.Index < len(originalIndexOf) {
			index = originalIndexOf[convErr.Index]
		}
		failures = append(failures, batchEventFailure{
			Index: index,
			Kind:  "conversion",
			Type:  convErr.Type,
			Error: convErr.Err.Error(),
		})
	}
	return failures
}

// aggregateBatchFailureMessage builds the single JSON error message returned
// when no event in the batch converted successfully.
func aggregateBatchFailureMessage(totalEvents int, failures []batchEventFailure) string {
	if len(failures) == 0 {
		return "no events in the CloudEvents batch were converted"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "all %d events in the CloudEvents batch failed conversion:", totalEvents)
	for _, f := range failures {
		fmt.Fprintf(&b, " [index %d", f.Index)
		if f.Type != "" {
			fmt.Fprintf(&b, " type %q", f.Type)
		}
		fmt.Fprintf(&b, "] %s;", f.Error)
	}
	return strings.TrimSuffix(b.String(), ";")
}

// rewriteBatchRequest replaces the request body/metadata with the rewritten
// OJS batch enqueue payload, mirroring the single-event rewrite performed by
// adaptCloudEventRequest.
func rewriteBatchRequest(r *http.Request, rewritten []byte) {
	r.Body = io.NopCloser(bytes.NewReader(rewritten))
	r.ContentLength = int64(len(rewritten))
	rewriteRequestTransportMetadata(r)
}

// setBatchFailureHeaders exposes aggregate partial-batch failure count/detail
// only via response headers (HeaderBatchFailureCount/HeaderBatchFailures),
// never the response body, so a downstream JSON batch response can never be
// corrupted by failure diagnostics. Headers are set on the real
// ResponseWriter before the downstream handler runs, since batch responses
// are intentionally passed through unbuffered/untransformed.
func setBatchFailureHeaders(w http.ResponseWriter, failures []batchEventFailure) {
	w.Header().Set(HeaderBatchFailureCount, fmt.Sprintf("%d", len(failures)))

	detail, err := json.Marshal(failures)
	if err != nil {
		// Should be unreachable for this well-defined struct; omit details
		// rather than risk emitting malformed header content.
		return
	}
	encoded := base64.StdEncoding.EncodeToString(detail)
	if len(encoded) <= maxBatchFailureHeaderBytes {
		w.Header().Set(HeaderBatchFailures, encoded)
		return
	}

	// Do not reflect arbitrarily large, attacker-controlled CloudEvent type
	// or decoder error text into response headers. Retain bounded correlation
	// detail (original index and failure category) for as many failures as fit;
	// HeaderBatchFailureCount still reports the aggregate total.
	encoded = encodeBatchFailureSummaries(failures, maxBatchFailureHeaderBytes)
	w.Header().Set(HeaderBatchFailures, encoded)
	w.Header().Set(HeaderBatchFailuresTruncated, "true")
}

func encodeBatchFailureSummaries(failures []batchEventFailure, maxEncodedBytes int) string {
	var raw bytes.Buffer
	raw.WriteByte('[')
	written := 0
	for _, failure := range failures {
		item, err := json.Marshal(batchFailureSummary{
			Index: failure.Index,
			Kind:  failure.Kind,
		})
		if err != nil {
			continue
		}

		separatorBytes := 0
		if written > 0 {
			separatorBytes = 1
		}
		// Reserve one byte for the closing bracket.
		if base64.StdEncoding.EncodedLen(raw.Len()+separatorBytes+len(item)+1) > maxEncodedBytes {
			break
		}
		if separatorBytes != 0 {
			raw.WriteByte(',')
		}
		raw.Write(item)
		written++
	}
	raw.WriteByte(']')
	return base64.StdEncoding.EncodeToString(raw.Bytes())
}

// setBatchDuplicateHeaders exposes aggregate batch duplicate count/detail
// only via response headers (HeaderBatchDuplicateCount/HeaderBatchDuplicates),
// mirroring setBatchFailureHeaders: never the response body, so a downstream
// JSON batch response can never be corrupted by duplicate diagnostics.
// Headers are set on the real ResponseWriter before the downstream handler
// runs (or before a 204/400 response is written for an all-duplicate or
// all-invalid batch), since batch responses are intentionally passed
// through unbuffered/untransformed.
func setBatchDuplicateHeaders(w http.ResponseWriter, duplicates []batchDuplicate) {
	w.Header().Set(HeaderBatchDuplicateCount, fmt.Sprintf("%d", len(duplicates)))

	detail, err := json.Marshal(duplicates)
	if err != nil {
		// Should be unreachable for this well-defined struct; omit details
		// rather than risk emitting malformed header content.
		return
	}
	encoded := base64.StdEncoding.EncodeToString(detail)
	if len(encoded) <= maxBatchFailureHeaderBytes {
		w.Header().Set(HeaderBatchDuplicates, encoded)
		return
	}

	// Do not reflect arbitrarily large, attacker-controlled CloudEvent id/
	// source text into response headers. Retain bounded correlation detail
	// (original index only) for as many duplicates as fit;
	// HeaderBatchDuplicateCount still reports the aggregate total.
	encoded = encodeBatchDuplicateSummaries(duplicates, maxBatchFailureHeaderBytes)
	w.Header().Set(HeaderBatchDuplicates, encoded)
	w.Header().Set(HeaderBatchDuplicatesTruncated, "true")
}

func encodeBatchDuplicateSummaries(duplicates []batchDuplicate, maxEncodedBytes int) string {
	var raw bytes.Buffer
	raw.WriteByte('[')
	written := 0
	for _, duplicate := range duplicates {
		item, err := json.Marshal(batchDuplicateSummary{Index: duplicate.Index})
		if err != nil {
			continue
		}

		separatorBytes := 0
		if written > 0 {
			separatorBytes = 1
		}
		// Reserve one byte for the closing bracket.
		if base64.StdEncoding.EncodedLen(raw.Len()+separatorBytes+len(item)+1) > maxEncodedBytes {
			break
		}
		if separatorBytes != 0 {
			raw.WriteByte(',')
		}
		raw.Write(item)
		written++
	}
	raw.WriteByte(']')
	return base64.StdEncoding.EncodeToString(raw.Bytes())
}
