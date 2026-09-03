// Package middleware provides HTTP middleware for CloudEvents ↔ OJS interoperability.
package middleware

import (
	"bufio"
	"bytes"
	"fmt"
	"net"
	"net/http"
	"strings"
)

// responseRecorder buffers a downstream handler's final HTTP response so it
// can be transformed into a CloudEvents-shaped response before being written
// to the real client connection.
//
// It mirrors the informational-response semantics of the standard net/http
// server (see net/http (*response).WriteHeader): non-101 1xx responses are
// forwarded to the underlying ResponseWriter immediately, using whatever
// headers are set at the time of each call, and never become the "final"
// response captured for transformation. 101 Switching Protocols is treated
// as final and passed straight through to the underlying writer, since the
// bytes that follow a protocol switch no longer belong to the OJS/CloudEvents
// HTTP exchange and must never be buffered, transformed, or rewritten.
type responseRecorder struct {
	underlying      http.ResponseWriter
	header          http.Header
	committedHeader http.Header
	body            bytes.Buffer
	statusCode      int
	statusObserved  bool

	// passthrough is set once the underlying connection has taken over the
	// response entirely (101 Switching Protocols, a successful Hijack, or a
	// Flush of the buffered response), so the interceptor must never render a
	// buffered/transformed final response afterward.
	passthrough bool

	// protocolTakeover distinguishes the subset of passthrough outcomes in
	// which the underlying connection itself was handed off -- 101 Switching
	// Protocols or a successful Hijack -- from a plain Flush of an ordinary
	// buffered response. A protocol takeover has no observable final HTTP
	// status this middleware can trust, so a CE-012 reservation must be
	// released (retryable) rather than committed after one.
	protocolTakeover bool
}

type responseCapture interface {
	http.ResponseWriter
	isPassthrough() bool
	passthroughOutcome() (statusObserved bool, statusCode int, protocolTakeover bool)
	response() capturedResponse
}

type flushErrorer interface {
	FlushError() error
}

func newResponseRecorder(w http.ResponseWriter) responseCapture {
	recorder := &responseRecorder{underlying: w, header: w.Header().Clone()}
	_, flushes := w.(http.Flusher)
	_, flushErrors := w.(flushErrorer)
	_, hijacks := w.(http.Hijacker)

	switch {
	case flushes && flushErrors && hijacks:
		return &flushingFlushErrorHijackingResponseRecorder{responseRecorder: recorder}
	case flushes && flushErrors:
		return &flushingFlushErrorResponseRecorder{responseRecorder: recorder}
	case flushes && hijacks:
		return &flushingHijackingResponseRecorder{responseRecorder: recorder}
	case flushErrors && hijacks:
		return &flushErrorHijackingResponseRecorder{responseRecorder: recorder}
	case flushes:
		return &flushingResponseRecorder{responseRecorder: recorder}
	case flushErrors:
		return &flushErrorResponseRecorder{responseRecorder: recorder}
	case hijacks:
		return &hijackingResponseRecorder{responseRecorder: recorder}
	default:
		return recorder
	}
}

func (r *responseRecorder) Header() http.Header {
	if r.passthrough {
		return r.underlying.Header()
	}
	return r.header
}

// Unwrap lets http.ResponseController reach optional transport capabilities
// (deadlines and full-duplex support) implemented by the underlying writer.
func (r *responseRecorder) Unwrap() http.ResponseWriter {
	return r.underlying
}

func (r *responseRecorder) WriteHeader(code int) {
	if r.passthrough || r.statusCode != 0 {
		// Already handed off to the underlying connection, or the final
		// response was already committed: any further call is superfluous.
		return
	}
	if code >= 100 && code < 200 && code != http.StatusSwitchingProtocols {
		r.forwardInformational(code)
		return
	}

	r.commit(code)
	r.statusObserved = true
	if code == http.StatusSwitchingProtocols {
		r.enterPassthrough()
	}
}

// forwardInformational immediately writes a non-101 1xx response to the
// underlying ResponseWriter using the headers currently set, without
// committing the recorder's final status.
func (r *responseRecorder) forwardInformational(code int) {
	replaceHeader(r.underlying.Header(), r.header)
	r.underlying.WriteHeader(code)
}

func (r *responseRecorder) commit(code int) {
	r.statusCode = code
	r.committedHeader = r.header.Clone()
}

// enterPassthrough writes the already-committed 101 response directly to the
// underlying ResponseWriter and marks the recorder so that all further writes
// bypass buffering/transformation entirely.
func (r *responseRecorder) enterPassthrough() {
	replaceHeader(r.underlying.Header(), r.header)
	r.underlying.WriteHeader(http.StatusSwitchingProtocols)
	r.passthrough = true
	r.protocolTakeover = true
}

func (r *responseRecorder) Write(b []byte) (int, error) {
	if r.passthrough {
		return r.underlying.Write(b)
	}
	if r.statusCode == 0 {
		r.WriteHeader(http.StatusOK)
	}
	return r.body.Write(b)
}

func (r *responseRecorder) hijack() (net.Conn, *bufio.ReadWriter, error) {
	hijacker, ok := r.underlying.(http.Hijacker)
	if !ok {
		return nil, nil, fmt.Errorf("middleware: underlying ResponseWriter does not support http.Hijacker")
	}
	if !r.passthrough && r.statusCode != 0 {
		r.forwardBufferedResponse()
	}
	conn, rw, err := hijacker.Hijack()
	if err != nil {
		return nil, nil, err
	}
	r.passthrough = true
	r.protocolTakeover = true
	return conn, rw, nil
}

func (r *responseRecorder) flush() {
	flusher := r.underlying.(http.Flusher)
	if !r.passthrough {
		if r.statusCode == 0 {
			// Flush commits an implicit 200 to the client, but it is not a
			// final status observed before passthrough. Keep that distinction
			// so CE-012 releases the reservation rather than treating a bare
			// Flush as confirmed downstream success.
			r.statusCode = http.StatusOK
			r.committedHeader = r.header.Clone()
		}
		r.forwardBufferedResponse()
	}
	flusher.Flush()
}

func (r *responseRecorder) flushError() error {
	flusher, ok := r.underlying.(flushErrorer)
	if !ok {
		return http.ErrNotSupported
	}
	if !r.passthrough {
		if r.statusCode == 0 {
			r.statusCode = http.StatusOK
			r.committedHeader = r.header.Clone()
		}
		r.forwardBufferedResponse()
	}
	return flusher.FlushError()
}

func (r *responseRecorder) forwardBufferedResponse() {
	header, trailer := captureResponseHeaderAndTrailer(r.committedHeader, r.header)
	replaceHeader(r.underlying.Header(), header)

	// Mark passthrough before touching the underlying writer so a write or
	// hijack failure cannot cause the interceptor to render a second response.
	r.passthrough = true
	r.underlying.WriteHeader(r.statusCode)
	if r.body.Len() > 0 {
		_, _ = r.underlying.Write(r.body.Bytes())
		r.body.Reset()
	}
	writeTrailer(r.underlying.Header(), header, trailer)
}

type hijackingResponseRecorder struct {
	*responseRecorder
}

func (r *hijackingResponseRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return r.hijack()
}

type flushingResponseRecorder struct {
	*responseRecorder
}

func (r *flushingResponseRecorder) Flush() {
	r.flush()
}

type flushErrorResponseRecorder struct {
	*responseRecorder
}

func (r *flushErrorResponseRecorder) FlushError() error {
	return r.flushError()
}

type flushingHijackingResponseRecorder struct {
	*responseRecorder
}

func (r *flushingHijackingResponseRecorder) Flush() {
	r.flush()
}

func (r *flushingHijackingResponseRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return r.hijack()
}

type flushingFlushErrorResponseRecorder struct {
	*responseRecorder
}

func (r *flushingFlushErrorResponseRecorder) Flush() {
	r.flush()
}

func (r *flushingFlushErrorResponseRecorder) FlushError() error {
	return r.flushError()
}

type flushErrorHijackingResponseRecorder struct {
	*responseRecorder
}

func (r *flushErrorHijackingResponseRecorder) FlushError() error {
	return r.flushError()
}

func (r *flushErrorHijackingResponseRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return r.hijack()
}

type flushingFlushErrorHijackingResponseRecorder struct {
	*responseRecorder
}

func (r *flushingFlushErrorHijackingResponseRecorder) Flush() {
	r.flush()
}

func (r *flushingFlushErrorHijackingResponseRecorder) FlushError() error {
	return r.flushError()
}

func (r *flushingFlushErrorHijackingResponseRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return r.hijack()
}

// isPassthrough reports whether the underlying connection has already taken
// over the response (flush, 101 Switching Protocols, or successful Hijack).
func (r *responseRecorder) isPassthrough() bool {
	return r.passthrough
}

// passthroughOutcome reports how a passthrough response was finalized so the
// interceptor can resolve a CE-012 reservation: whether any final status was
// observed, what it was, and whether the underlying connection was taken over
// at the protocol level (101 Switching Protocols or Hijack) rather than
// merely flushed. A committed 101 leaves statusCode == http.StatusSwitching-
// Protocols but is still reported as a protocol takeover.
func (r *responseRecorder) passthroughOutcome() (bool, int, bool) {
	return r.statusObserved, r.statusCode, r.protocolTakeover
}

func (r *responseRecorder) response() capturedResponse {
	if r.statusCode == 0 {
		// A handler that returns normally without Write or WriteHeader has
		// completed an implicit 200 response under net/http semantics. The
		// non-passthrough caller therefore treats this synthesized status as
		// a successful downstream outcome for CE-012 finalization.
		r.statusCode = http.StatusOK
		r.committedHeader = r.header.Clone()
	}
	header, trailer := captureResponseHeaderAndTrailer(r.committedHeader, r.header)
	return capturedResponse{
		header:         header,
		trailer:        trailer,
		statusCode:     r.statusCode,
		statusObserved: r.statusObserved,
		body:           append([]byte(nil), r.body.Bytes()...),
	}
}

// captureResponseHeaderAndTrailer splits the first-final committed header
// snapshot from any trailer values (declared via "Trailer" or set with the
// http.TrailerPrefix convention) assigned any time up to the end of the
// handler's execution.
func captureResponseHeaderAndTrailer(committedHeader, finalHeader http.Header) (http.Header, http.Header) {
	header := committedHeader.Clone()
	trailer := make(http.Header)

	for name := range declaredTrailerNames(committedHeader) {
		if values, ok := finalHeader[name]; ok {
			trailer[name] = append([]string(nil), values...)
		}
		header.Del(name)
	}

	for key, values := range finalHeader {
		if !strings.HasPrefix(key, http.TrailerPrefix) {
			continue
		}
		name := strings.TrimPrefix(key, http.TrailerPrefix)
		if name != "" {
			trailer[name] = append(trailer[name], values...)
		}
		header.Del(key)
	}

	return header, trailer
}
