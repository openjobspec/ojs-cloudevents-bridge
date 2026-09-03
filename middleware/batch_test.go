package middleware

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/openjobspec/ojs-cloudevents-bridge/bridge"
)

// batchCloudEvent builds one minimal, valid CloudEvent map for use as an
// element of a application/cloudevents-batch+json request body.
func batchCloudEvent(id, ceType, source string, data map[string]any) map[string]any {
	ce := map[string]any{
		"specversion": "1.0",
		"id":          id,
		"type":        ceType,
		"source":      source,
	}
	if data != nil {
		ce["datacontenttype"] = "application/json"
		ce["data"] = data
	}
	return ce
}

func batchRequest(t *testing.T, events []any) *http.Request {
	t.Helper()
	body, err := json.Marshal(events)
	if err != nil {
		t.Fatalf("marshal batch request: %v", err)
	}
	req := httptest.NewRequest("POST", "/jobs/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", contentTypeCEBatch)
	return req
}

func batchInterceptor(next http.Handler, opts ...Option) http.Handler {
	typeMap := WithBridgeOptions(bridge.WithTypeMap(map[string]string{
		"com.test.event.a": "test.process.a",
		"com.test.event.b": "test.process.b",
		"com.test.event.c": "test.process.c",
	}))
	return CloudEventInterceptor(append([]Option{typeMap}, opts...)...)(next)
}

func TestBatchResponseObserver_MirrorsUnderlyingCapabilitiesAndUnwraps(t *testing.T) {
	tests := []struct {
		name       string
		writer     http.ResponseWriter
		flusher    bool
		hijacker   bool
		flushError bool
	}{
		{name: "base", writer: newSequencedResponseWriter()},
		{name: "flusher", writer: newFlushableResponseWriter(), flusher: true},
		{name: "hijacker", writer: newHijackableResponseWriter(), hijacker: true},
		{name: "flush error", writer: newFlushErrorResponseWriter(nil), flushError: true},
		{
			name:       "all capabilities",
			writer:     newFlushErrorHijackableResponseWriter(nil),
			flusher:    true,
			hijacker:   true,
			flushError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			observer := newBatchResponseObserver(tt.writer)
			if _, ok := observer.(http.Flusher); ok != tt.flusher {
				t.Errorf("http.Flusher exposed = %v, want %v", ok, tt.flusher)
			}
			if _, ok := observer.(http.Hijacker); ok != tt.hijacker {
				t.Errorf("http.Hijacker exposed = %v, want %v", ok, tt.hijacker)
			}
			if _, ok := observer.(flushErrorer); ok != tt.flushError {
				t.Errorf("FlushError exposed = %v, want %v", ok, tt.flushError)
			}
			unwrapper, ok := observer.(interface{ Unwrap() http.ResponseWriter })
			if !ok {
				t.Fatal("batch observer does not expose Unwrap for http.ResponseController")
			}
			if got := unwrapper.Unwrap(); got != tt.writer {
				t.Errorf("Unwrap() = %T, want the underlying %T", got, tt.writer)
			}
		})
	}
}

func TestCloudEventInterceptor_BatchResponseControllerForwardsTransportControls(t *testing.T) {
	readDeadline := time.Date(2026, time.August, 3, 12, 0, 0, 0, time.UTC)
	writeDeadline := readDeadline.Add(time.Minute)
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		controller := http.NewResponseController(w)
		if err := controller.SetReadDeadline(readDeadline); err != nil {
			t.Errorf("SetReadDeadline: %v", err)
		}
		if err := controller.SetWriteDeadline(writeDeadline); err != nil {
			t.Errorf("SetWriteDeadline: %v", err)
		}
		if err := controller.EnableFullDuplex(); err != nil {
			t.Errorf("EnableFullDuplex: %v", err)
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	writer := newControllerResponseWriter()

	handler.ServeHTTP(writer, batchRequest(t, []any{
		batchCloudEvent("ce_controller", "com.test.event.a", "https://example.com", nil),
	}))

	if !writer.readDeadline.Equal(readDeadline) {
		t.Errorf("read deadline = %v, want %v", writer.readDeadline, readDeadline)
	}
	if !writer.writeDeadline.Equal(writeDeadline) {
		t.Errorf("write deadline = %v, want %v", writer.writeDeadline, writeDeadline)
	}
	if !writer.fullDuplex {
		t.Error("EnableFullDuplex was not forwarded to the underlying writer")
	}
	if got := writer.finalCode(); got != http.StatusAccepted {
		t.Errorf("status = %d, want %d", got, http.StatusAccepted)
	}
}

func TestCloudEventInterceptor_BatchResponseControllerForwardsFlushError(t *testing.T) {
	flushErr := errors.New("batch flush failed")
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"jobs":[],"count":0}`))
		if err := http.NewResponseController(w).Flush(); !errors.Is(err, flushErr) {
			t.Errorf("ResponseController.Flush() error = %v, want %v", err, flushErr)
		}
	}))
	writer := newFlushErrorResponseWriter(flushErr)

	handler.ServeHTTP(writer, batchRequest(t, []any{
		batchCloudEvent("ce_flush_error", "com.test.event.a", "https://example.com", nil),
	}))

	if writer.flushCalls != 1 {
		t.Errorf("FlushError calls = %d, want 1", writer.flushCalls)
	}
	if got := writer.finalCode(); got != http.StatusAccepted {
		t.Errorf("status = %d, want %d", got, http.StatusAccepted)
	}
}

func TestCloudEventInterceptor_BatchContentTypeRecognizedWithParametersAndCase(t *testing.T) {
	called := false
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusCreated)
	}))

	req := batchRequest(t, []any{batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil)})
	req.Header.Set("Content-Type", "Application/CloudEvents-Batch+JSON; charset=utf-8")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if !called {
		t.Fatal("expected the batch content type to be recognized and forwarded")
	}
	if rec.Code != http.StatusCreated {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
}

func TestCloudEventInterceptor_BatchAllEventsConvertAndPreserveOrder(t *testing.T) {
	var receivedBody map[string]any
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if ct := r.Header.Get("Content-Type"); ct != contentTypeJSON {
			t.Errorf("Content-Type after conversion = %q, want %q", ct, contentTypeJSON)
		}
		if err := json.NewDecoder(r.Body).Decode(&receivedBody); err != nil {
			t.Fatalf("decode rewritten batch body: %v", err)
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"jobs":[],"count":0}`))
	}))

	req := batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", map[string]any{"n": 1}),
		batchCloudEvent("ce_2", "com.test.event.b", "https://example.com", map[string]any{"n": 2}),
		batchCloudEvent("ce_3", "com.test.event.c", "https://example.com", map[string]any{"n": 3}),
	})
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
	if got := rec.Header().Get(HeaderBatchFailureCount); got != "" {
		t.Errorf("HeaderBatchFailureCount = %q, want unset for a fully successful batch", got)
	}

	jobs, ok := receivedBody["jobs"].([]any)
	if !ok || len(jobs) != 3 {
		t.Fatalf("jobs = %#v, want 3 rewritten jobs", receivedBody["jobs"])
	}
	wantTypes := []string{"test.process.a", "test.process.b", "test.process.c"}
	for i, want := range wantTypes {
		job, ok := jobs[i].(map[string]any)
		if !ok {
			t.Fatalf("jobs[%d] = %#v, want an object", i, jobs[i])
		}
		if got := job["type"]; got != want {
			t.Errorf("jobs[%d].type = %v, want %q", i, got, want)
		}
	}
}

func TestCloudEventInterceptor_BatchPartialFailureForwardsValidJobsAndExposesHeaders(t *testing.T) {
	var receivedBody map[string]any
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&receivedBody); err != nil {
			t.Fatalf("decode rewritten batch body: %v", err)
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"jobs":[{"id":"job_1"}],"count":1}`))
	}))

	req := batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil), // valid
		batchCloudEvent("ce_2", "com.unknown.type", "https://example.com", nil), // unresolvable type: fails
		batchCloudEvent("ce_3", "com.test.event.b", "https://example.com", nil), // valid
	})
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
	// The downstream JSON body must be completely unaffected by the failure.
	if got := rec.Body.String(); got != `{"jobs":[{"id":"job_1"}],"count":1}` {
		t.Errorf("body = %q, want unmodified downstream batch response", got)
	}

	jobs, ok := receivedBody["jobs"].([]any)
	if !ok || len(jobs) != 2 {
		t.Fatalf("jobs = %#v, want 2 rewritten jobs (the failing event excluded)", receivedBody["jobs"])
	}

	if got := rec.Header().Get(HeaderBatchFailureCount); got != "1" {
		t.Errorf("%s = %q, want %q", HeaderBatchFailureCount, got, "1")
	}
	if got := rec.Header().Get(HeaderBatchFailuresTruncated); got != "" {
		t.Errorf("%s = %q, want unset for bounded full details", HeaderBatchFailuresTruncated, got)
	}
	encoded := rec.Header().Get(HeaderBatchFailures)
	if encoded == "" {
		t.Fatal("expected non-empty HeaderBatchFailures")
	}
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("%s is not valid base64: %v", HeaderBatchFailures, err)
	}
	var failures []batchEventFailure
	if err := json.Unmarshal(decoded, &failures); err != nil {
		t.Fatalf("%s does not decode to valid JSON: %v", HeaderBatchFailures, err)
	}
	if len(failures) != 1 {
		t.Fatalf("failures = %#v, want exactly 1 entry", failures)
	}
	if failures[0].Index != 1 {
		t.Errorf("failures[0].Index = %d, want 1 (the original batch position)", failures[0].Index)
	}
	if failures[0].Kind != "conversion" {
		t.Errorf("failures[0].Kind = %q, want conversion", failures[0].Kind)
	}
	if failures[0].Type != "com.unknown.type" {
		t.Errorf("failures[0].Type = %q, want %q", failures[0].Type, "com.unknown.type")
	}
	if failures[0].Error == "" {
		t.Error("expected a non-empty error message")
	}
}

func TestCloudEventInterceptor_BatchPartialSuccessUsesExactOJSHTTPShape(t *testing.T) {
	var rewrittenBody []byte
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var err error
		rewrittenBody, err = io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read rewritten batch body: %v", err)
		}
		if err := validateBackendStyleBatchEnqueueRequest(rewrittenBody); err != nil {
			t.Fatalf("backend-style batch validation failed: %v", err)
		}
		w.WriteHeader(http.StatusAccepted)
	}))

	req := batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil),
		batchCloudEvent("ce_2", "com.unknown.type", "https://example.com", nil),
		batchCloudEvent("ce_3", "com.test.event.b", "https://example.com", map[string]any{
			"account_id": 9007199254740993,
		}),
	})
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusAccepted)
	}
	const want = `{"jobs":[{"type":"test.process.a","args":[],"meta":{"trigger_event_id":"ce_1","trigger_source":"https://example.com"}},{"type":"test.process.b","args":[{"account_id":9007199254740993}],"meta":{"trigger_event_id":"ce_3","trigger_source":"https://example.com"}}]}`
	if got := string(rewrittenBody); got != want {
		t.Errorf("rewritten batch JSON = %s, want %s", got, want)
	}
	if got := rec.Header().Get(HeaderBatchFailureCount); got != "1" {
		t.Errorf("%s = %q, want 1", HeaderBatchFailureCount, got)
	}
}

func TestCloudEventInterceptor_BatchFailureDetailsHeaderIsBounded(t *testing.T) {
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"jobs":[{"id":"job_1"}],"count":1}`))
	}))

	req := batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil),
		batchCloudEvent("ce_2", strings.Repeat("attacker-controlled-type", 20_000), "https://example.com", nil),
	})
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
	if got := rec.Header().Get(HeaderBatchFailureCount); got != "1" {
		t.Errorf("%s = %q, want 1", HeaderBatchFailureCount, got)
	}
	if got := rec.Header().Get(HeaderBatchFailuresTruncated); got != "true" {
		t.Errorf("%s = %q, want true", HeaderBatchFailuresTruncated, got)
	}
	encoded := rec.Header().Get(HeaderBatchFailures)
	if len(encoded) > maxBatchFailureHeaderBytes {
		t.Fatalf("%s length = %d, want at most %d", HeaderBatchFailures, len(encoded), maxBatchFailureHeaderBytes)
	}
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("%s is not valid base64: %v", HeaderBatchFailures, err)
	}
	var summaries []batchFailureSummary
	if err := json.Unmarshal(decoded, &summaries); err != nil {
		t.Fatalf("%s does not decode to valid summary JSON: %v", HeaderBatchFailures, err)
	}
	if len(summaries) != 1 || summaries[0].Index != 1 || summaries[0].Kind != "conversion" {
		t.Fatalf("summaries = %#v, want conversion failure at index 1", summaries)
	}
	if strings.Contains(string(decoded), "attacker-controlled-type") {
		t.Fatal("bounded failure summary must not reflect the attacker-controlled type")
	}
}

func TestCloudEventInterceptor_BatchAllFailuresReturn400WithAggregateErrorAndDoNotForward(t *testing.T) {
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called when every event in the batch fails to convert")
	}))

	req := batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.unknown.type.one", "https://example.com", nil),
		batchCloudEvent("ce_2", "com.unknown.type.two", "https://example.com", nil),
	})
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
	if got := rec.Header().Get("Content-Type"); got != contentTypeJSON {
		t.Errorf("Content-Type = %q, want %q", got, contentTypeJSON)
	}
	var decoded map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("error body is not valid JSON: %v", err)
	}
	if !strings.Contains(decoded["error"], "com.unknown.type.one") || !strings.Contains(decoded["error"], "com.unknown.type.two") {
		t.Errorf("error = %q, want it to mention both failing event types", decoded["error"])
	}
}

func TestCloudEventInterceptor_BatchMalformedOnlyRemainsJSON400AndDoesNotForward(t *testing.T) {
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called when every batch element is malformed")
	}))

	req := httptest.NewRequest(
		"POST",
		"/jobs/batch",
		strings.NewReader(`[{"specversion":"1.0","id":123,"type":"com.test.event.a","source":"https://example.com"}]`),
	)
	req.Header.Set("Content-Type", contentTypeCEBatch)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
	if got := rec.Header().Get("Content-Type"); got != contentTypeJSON {
		t.Errorf("Content-Type = %q, want %q", got, contentTypeJSON)
	}
	var decoded map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("error body is not valid JSON: %v", err)
	}
	if !strings.Contains(decoded["error"], "invalid CloudEvent JSON") {
		t.Errorf("error = %q, want malformed-event context", decoded["error"])
	}
}

func TestCloudEventInterceptor_BatchAllFilteredReturns204AndDoesNotForward(t *testing.T) {
	tests := []struct {
		name string
		opt  bridge.Option
	}{
		{
			name: "filter",
			opt:  bridge.WithFilter(func(string) bool { return false }),
		},
		{
			name: "allowed types",
			opt:  bridge.WithAllowedTypes("com.other.event"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := batchInterceptor(
				http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					t.Error("next handler should not be called when every event is filtered")
				}),
				WithBridgeOptions(tt.opt),
			)

			req := batchRequest(t, []any{
				batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil),
				batchCloudEvent("ce_2", "com.test.event.b", "https://example.com", nil),
			})
			rec := httptest.NewRecorder()

			handler.ServeHTTP(rec, req)

			if rec.Code != http.StatusNoContent {
				t.Fatalf("status = %d, want %d", rec.Code, http.StatusNoContent)
			}
			if rec.Body.Len() != 0 {
				t.Errorf("body = %q, want empty", rec.Body.String())
			}
			if got := rec.Header().Get(HeaderBatchFailureCount); got != "" {
				t.Errorf("%s = %q, want unset", HeaderBatchFailureCount, got)
			}
		})
	}
}

func TestCloudEventInterceptor_BatchAllInvalidFilteredReturnsJSON400(t *testing.T) {
	handler := batchInterceptor(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t.Error("next handler should not be called when every filtered event is invalid")
		}),
		WithBridgeOptions(bridge.WithAllowedTypes("com.other.event")),
	)

	firstInvalid := batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil)
	delete(firstInvalid, "source")
	secondInvalid := batchCloudEvent("ce_2", "com.test.event.b", "https://example.com", nil)
	delete(secondInvalid, "source")
	req := batchRequest(t, []any{
		firstInvalid,
		secondInvalid,
	})
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
	if got := rec.Header().Get("Content-Type"); got != contentTypeJSON {
		t.Errorf("Content-Type = %q, want %q", got, contentTypeJSON)
	}
	var decoded map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("error body is not valid JSON: %v", err)
	}
	for _, context := range []string{
		"index 0",
		`type "com.test.event.a"`,
		"index 1",
		`type "com.test.event.b"`,
	} {
		if !strings.Contains(decoded["error"], context) {
			t.Errorf("error = %q, want %q", decoded["error"], context)
		}
	}
}

func TestCloudEventInterceptor_BatchInvalidFilteredEventAddsFailureMetadata(t *testing.T) {
	var receivedBody map[string]any
	handler := batchInterceptor(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if err := json.NewDecoder(r.Body).Decode(&receivedBody); err != nil {
				t.Fatalf("decode rewritten batch body: %v", err)
			}
			w.WriteHeader(http.StatusCreated)
		}),
		WithBridgeOptions(bridge.WithAllowedTypes("org.openjobspec.trigger.email.send")),
	)

	invalidFiltered := batchCloudEvent("ce_2", "com.test.event.b", "https://example.com", nil)
	delete(invalidFiltered, "source")
	req := batchRequest(t, []any{
		batchCloudEvent("ce_1", "org.openjobspec.trigger.email.send", "https://example.com", nil),
		invalidFiltered,
		batchCloudEvent("ce_3", "com.test.event.c", "https://example.com", nil),
	})
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
	jobs, ok := receivedBody["jobs"].([]any)
	if !ok || len(jobs) != 1 {
		t.Fatalf("jobs = %#v, want only the selected valid event", receivedBody["jobs"])
	}
	if got := rec.Header().Get(HeaderBatchFailureCount); got != "1" {
		t.Errorf("%s = %q, want 1", HeaderBatchFailureCount, got)
	}

	encoded := rec.Header().Get(HeaderBatchFailures)
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("%s is not valid base64: %v", HeaderBatchFailures, err)
	}
	var failures []batchEventFailure
	if err := json.Unmarshal(decoded, &failures); err != nil {
		t.Fatalf("decode failures: %v", err)
	}
	if len(failures) != 1 {
		t.Fatalf("failures = %#v, want exactly one invalid filtered event", failures)
	}
	if failures[0].Index != 1 || failures[0].Type != "com.test.event.b" {
		t.Errorf("failure = %#v, want index 1 and type com.test.event.b", failures[0])
	}
	if failures[0].Kind != "conversion" || !strings.Contains(failures[0].Error, "invalid CloudEvent") {
		t.Errorf("failure = %#v, want structural validation conversion context", failures[0])
	}
}

func TestCloudEventInterceptor_BatchIndividualMalformedElementDoesNotBlockOthers(t *testing.T) {
	var receivedBody map[string]any
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&receivedBody); err != nil {
			t.Fatalf("decode rewritten batch body: %v", err)
		}
		w.WriteHeader(http.StatusCreated)
	}))

	// The second element's "id" has the wrong JSON type (a number instead of
	// a string), which is a syntactically valid JSON value but fails to
	// unmarshal into a cloudevents.Event: it must not prevent the third,
	// valid element from being parsed and converted.
	rawBody := `[
		{"specversion":"1.0","id":"ce_1","type":"com.test.event.a","source":"https://example.com"},
		{"specversion":"1.0","id":123,"type":"com.test.event.b","source":"https://example.com"},
		{"specversion":"1.0","id":"ce_3","type":"com.test.event.c","source":"https://example.com"}
	]`
	req := httptest.NewRequest("POST", "/jobs/batch", strings.NewReader(rawBody))
	req.Header.Set("Content-Type", contentTypeCEBatch)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
	jobs, ok := receivedBody["jobs"].([]any)
	if !ok || len(jobs) != 2 {
		t.Fatalf("jobs = %#v, want 2 rewritten jobs (index 0 and index 2)", receivedBody["jobs"])
	}
	if got := rec.Header().Get(HeaderBatchFailureCount); got != "1" {
		t.Errorf("%s = %q, want %q", HeaderBatchFailureCount, got, "1")
	}
	encoded := rec.Header().Get(HeaderBatchFailures)
	decoded, _ := base64.StdEncoding.DecodeString(encoded)
	var failures []batchEventFailure
	if err := json.Unmarshal(decoded, &failures); err != nil {
		t.Fatalf("decode failures: %v", err)
	}
	if len(failures) != 1 || failures[0].Index != 1 {
		t.Fatalf("failures = %#v, want exactly one entry at index 1", failures)
	}
}

func TestCloudEventInterceptor_BatchExceedingMaxEventsReturns400(t *testing.T) {
	handler := batchInterceptor(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t.Error("next handler should not be called for an over-limit batch")
		}),
		WithMaxBatchEvents(2),
	)

	req := batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil),
		batchCloudEvent("ce_2", "com.test.event.b", "https://example.com", nil),
		batchCloudEvent("ce_3", "com.test.event.c", "https://example.com", nil),
	})
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
}

func TestCloudEventInterceptor_BatchAtMaxEventsIsAccepted(t *testing.T) {
	handler := batchInterceptor(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
		}),
		WithMaxBatchEvents(2),
	)

	req := batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil),
		batchCloudEvent("ce_2", "com.test.event.b", "https://example.com", nil),
	})
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
}

func TestCloudEventInterceptor_BatchDefaultMaxEventsIs100(t *testing.T) {
	if DefaultMaxBatchEvents != 100 {
		t.Errorf("DefaultMaxBatchEvents = %d, want 100", DefaultMaxBatchEvents)
	}

	events := make([]any, DefaultMaxBatchEvents+1)
	for i := range events {
		events[i] = batchCloudEvent("ce_"+strconv.Itoa(i), "com.test.event.a", "https://example.com", nil)
	}
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called when the default batch size limit is exceeded")
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, batchRequest(t, events))

	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
}

func TestCloudEventInterceptor_BatchBodyExceedingMaxBodyBytesReturns413(t *testing.T) {
	events := []any{batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", map[string]any{"padding": strings.Repeat("x", 64)})}
	body, err := json.Marshal(events)
	if err != nil {
		t.Fatalf("marshal batch: %v", err)
	}

	handler := batchInterceptor(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t.Error("next handler should not be called for an oversized batch body")
		}),
		WithMaxBodyBytes(int64(len(body)-1)),
	)

	req := httptest.NewRequest("POST", "/jobs/batch", bytes.NewReader(body))
	req.Header.Set("Content-Type", contentTypeCEBatch)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusRequestEntityTooLarge)
	}
}

// TestCloudEventInterceptor_BatchEmptyArrayReturns204NoOp proves finding
// CEB-049: an empty structured batch is a well-formed no-op acknowledged with
// 204 No Content and never forwarded downstream, rather than a caller error.
func TestCloudEventInterceptor_BatchEmptyArrayReturns204NoOp(t *testing.T) {
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called for an empty batch")
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, batchRequest(t, []any{}))

	if rec.Code != http.StatusNoContent {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusNoContent)
	}
	if rec.Body.Len() != 0 {
		t.Errorf("body = %q, want empty", rec.Body.String())
	}
}

// TestCloudEventInterceptor_BatchMixedSpecVersionsReturns400 proves finding
// CEB-049: a non-empty batch whose events do not all share one specversion is
// rejected with a bounded JSON 400 before any conversion, and never
// forwarded downstream.
func TestCloudEventInterceptor_BatchMixedSpecVersionsReturns400(t *testing.T) {
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called for a mixed-specversion batch")
	}))

	body := `[
		{"specversion":"1.0","id":"ce_1","type":"com.test.event.a","source":"https://example.com"},
		{"specversion":"0.3","id":"ce_2","type":"com.test.event.b","source":"https://example.com"}
	]`
	req := httptest.NewRequest("POST", "/jobs/batch", strings.NewReader(body))
	req.Header.Set("Content-Type", contentTypeCEBatch)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
	var parsed map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &parsed); err != nil {
		t.Fatalf("400 body is not valid JSON: %v (body=%q)", err, rec.Body.String())
	}
	if parsed["error"] == "" {
		t.Errorf("400 JSON body missing error message: %q", rec.Body.String())
	}
}

func TestCloudEventInterceptor_BatchMalformedElementCannotBypassMixedSpecVersionCheck(t *testing.T) {
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called when any declared batch specversion differs")
	}))

	// The second element is malformed in an unrelated field (numeric id), but
	// its declared 0.3 specversion must still participate in the batch-wide
	// check performed before full event parsing/conversion.
	body := `[
		{"specversion":"1.0","id":"ce_1","type":"com.test.event.a","source":"https://example.com"},
		{"specversion":"0.3","id":123,"type":"com.test.event.b","source":"https://example.com"}
	]`
	req := httptest.NewRequest("POST", "/jobs/batch", strings.NewReader(body))
	req.Header.Set("Content-Type", contentTypeCEBatch)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d (body=%q)", rec.Code, http.StatusBadRequest, rec.Body.String())
	}
	var parsed map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &parsed); err != nil {
		t.Fatalf("400 body is not valid JSON: %v (body=%q)", err, rec.Body.String())
	}
	if parsed["error"] == "" {
		t.Errorf("400 JSON body missing error message: %q", rec.Body.String())
	}
}

// TestCloudEventInterceptor_BatchUniformSpecVersionProceeds confirms the
// converse of CEB-049: a non-empty batch whose events all share one
// specversion is converted and forwarded normally.
func TestCloudEventInterceptor_BatchUniformSpecVersionProceeds(t *testing.T) {
	var forwarded bool
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		forwarded = true
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"jobs":[],"count":0}`))
	}))

	req := batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil),
		batchCloudEvent("ce_2", "com.test.event.b", "https://example.com", nil),
	})
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if !forwarded {
		t.Error("a uniform-specversion batch must be forwarded downstream")
	}
	if rec.Code != http.StatusCreated {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
}

func TestCloudEventInterceptor_BatchMalformedJSONReturns400(t *testing.T) {
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called for a malformed batch body")
	}))

	req := httptest.NewRequest("POST", "/jobs/batch", strings.NewReader(`{"not":"an array"}`))
	req.Header.Set("Content-Type", contentTypeCEBatch)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
}

func TestCloudEventInterceptor_BatchRejectsTopLevelNull(t *testing.T) {
	called := false
	handler := batchInterceptor(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		called = true
	}))

	req := httptest.NewRequest("POST", "/jobs/batch", strings.NewReader("null"))
	req.Header.Set("Content-Type", contentTypeCEBatch)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if called {
		t.Error("next handler must not be called for a top-level JSON null batch")
	}
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
	if !strings.Contains(rec.Body.String(), "JSON array") {
		t.Errorf("body = %q, want JSON-array validation context", rec.Body.String())
	}
}

// TestCloudEventInterceptor_BatchResponseIsNeverTransformedIntoLifecycleCloudEvent
// verifies spec § 10.3 / CE-017: a batch response is passed straight
// through even when its shape happens to resemble a single enqueued job,
// since implementations MUST NOT represent OJS job envelopes directly as
// CloudEvents and no standards-backed batch-response-to-single-CloudEvent
// mapping exists.
func TestCloudEventInterceptor_BatchResponseIsNeverTransformedIntoLifecycleCloudEvent(t *testing.T) {
	const downstreamBody = `{"id":"job_123","type":"test.process.a","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"}`
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", contentTypeJSON)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(downstreamBody))
	}))

	req := batchRequest(t, []any{batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil)})
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if got := rec.Header().Get("Content-Type"); got != contentTypeJSON {
		t.Errorf("Content-Type = %q, want unchanged %q (no lifecycle CloudEvent transformation)", got, contentTypeJSON)
	}
	if got := rec.Body.String(); got != downstreamBody {
		t.Errorf("body = %q, want unchanged downstream batch response", got)
	}
}

func TestCloudEventInterceptor_BatchRewritesToExistingBatchEnqueueShape(t *testing.T) {
	var raw map[string]json.RawMessage
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
			t.Fatalf("decode rewritten batch body: %v", err)
		}
		w.WriteHeader(http.StatusCreated)
	}))

	req := batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", map[string]any{"amount": 100}),
	})
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
	if _, ok := raw["jobs"]; !ok {
		t.Fatal(`rewritten batch body must have a top-level "jobs" array`)
	}
	var jobs []map[string]any
	if err := json.Unmarshal(raw["jobs"], &jobs); err != nil {
		t.Fatalf("decode jobs array: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("jobs = %#v, want exactly 1 entry", jobs)
	}
	if got := jobs[0]["type"]; got != "test.process.a" {
		t.Errorf("jobs[0].type = %v, want %q", got, "test.process.a")
	}
	meta, ok := jobs[0]["meta"].(map[string]any)
	if !ok {
		t.Fatal("expected jobs[0].meta with trigger correlation metadata")
	}
	if meta["trigger_event_id"] != "ce_1" {
		t.Errorf("trigger_event_id = %v, want ce_1", meta["trigger_event_id"])
	}
}

// --- CE-012 deduplication (batch path) ---

func TestCloudEventInterceptor_BatchDuplicateFromPriorBatchIsSkippedAndReported(t *testing.T) {
	var forwarded []map[string]any
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode rewritten batch body: %v", err)
		}
		forwarded = append(forwarded, body)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"jobs":[],"count":0}`))
	}))

	// The first batch commits "ce_1"'s (source, id) reservation after the
	// downstream handler returns a successful final status.
	firstReq := batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil),
	})
	firstRec := httptest.NewRecorder()
	handler.ServeHTTP(firstRec, firstReq)
	if firstRec.Code != http.StatusCreated {
		t.Fatalf("first batch status = %d, want %d", firstRec.Code, http.StatusCreated)
	}

	// The second batch resends "ce_1" (now a duplicate) alongside a new
	// "ce_2": the duplicate must be skipped while "ce_2" is still forwarded.
	secondReq := batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil),
		batchCloudEvent("ce_2", "com.test.event.b", "https://example.com", nil),
	})
	secondRec := httptest.NewRecorder()
	handler.ServeHTTP(secondRec, secondReq)

	if secondRec.Code != http.StatusCreated {
		t.Fatalf("second batch status = %d, want %d", secondRec.Code, http.StatusCreated)
	}
	if len(forwarded) != 2 {
		t.Fatalf("forwarded downstream batch requests = %d, want 2", len(forwarded))
	}
	jobs, ok := forwarded[1]["jobs"].([]any)
	if !ok || len(jobs) != 1 {
		t.Fatalf("second batch forwarded jobs = %#v, want exactly the 1 non-duplicate job", forwarded[1]["jobs"])
	}
	job, ok := jobs[0].(map[string]any)
	if !ok {
		t.Fatalf("jobs[0] = %#v, want an object", jobs[0])
	}
	if got := job["type"]; got != "test.process.b" {
		t.Errorf("forwarded job type = %v, want test.process.b (ce_2, not the duplicate ce_1)", got)
	}

	if got := secondRec.Header().Get(HeaderBatchDuplicateCount); got != "1" {
		t.Errorf("%s = %q, want %q", HeaderBatchDuplicateCount, got, "1")
	}
	if got := secondRec.Header().Get(HeaderBatchFailureCount); got != "" {
		t.Errorf("%s = %q, want unset: a duplicate is not a conversion failure", HeaderBatchFailureCount, got)
	}
	encoded := secondRec.Header().Get(HeaderBatchDuplicates)
	if encoded == "" {
		t.Fatal("expected non-empty HeaderBatchDuplicates")
	}
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("%s is not valid base64: %v", HeaderBatchDuplicates, err)
	}
	var duplicates []batchDuplicate
	if err := json.Unmarshal(decoded, &duplicates); err != nil {
		t.Fatalf("%s does not decode to valid JSON: %v", HeaderBatchDuplicates, err)
	}
	if len(duplicates) != 1 {
		t.Fatalf("duplicates = %#v, want exactly 1 entry", duplicates)
	}
	if duplicates[0].Index != 0 {
		t.Errorf("duplicates[0].Index = %d, want 0 (ce's original position in the second batch)", duplicates[0].Index)
	}
	if duplicates[0].ID != "ce_1" || duplicates[0].Source != "https://example.com" {
		t.Errorf("duplicates[0] = %+v, want id ce_1 / source https://example.com", duplicates[0])
	}
}

func TestCloudEventInterceptor_BatchFailedDownstreamReleasesReservationsForRetry(t *testing.T) {
	var downstreamCalls int
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		if downstreamCalls == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"temporarily unavailable"}`))
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"jobs":[],"count":0}`))
	}))

	event := []any{
		batchCloudEvent("ce_retry", "com.test.event.a", "https://example.com", nil),
	}

	firstRec := httptest.NewRecorder()
	handler.ServeHTTP(firstRec, batchRequest(t, event))
	if firstRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("first batch status = %d, want %d", firstRec.Code, http.StatusServiceUnavailable)
	}

	secondRec := httptest.NewRecorder()
	handler.ServeHTTP(secondRec, batchRequest(t, event))
	if secondRec.Code != http.StatusCreated {
		t.Fatalf("retry batch status = %d, want %d", secondRec.Code, http.StatusCreated)
	}
	if downstreamCalls != 2 {
		t.Fatalf("downstream calls after retry = %d, want 2", downstreamCalls)
	}
	if got := secondRec.Header().Get(HeaderBatchDuplicateCount); got != "" {
		t.Errorf("%s on retry = %q, want unset after failed reservation was released", HeaderBatchDuplicateCount, got)
	}

	thirdRec := httptest.NewRecorder()
	handler.ServeHTTP(thirdRec, batchRequest(t, event))
	if thirdRec.Code != http.StatusNoContent {
		t.Errorf("post-success duplicate status = %d, want %d", thirdRec.Code, http.StatusNoContent)
	}
	if downstreamCalls != 2 {
		t.Errorf("downstream calls after post-success duplicate = %d, want 2", downstreamCalls)
	}
	if got := thirdRec.Header().Get(HeaderBatchDuplicateCount); got != "1" {
		t.Errorf("%s = %q, want %q", HeaderBatchDuplicateCount, got, "1")
	}
}

func TestCloudEventInterceptor_BatchAllDuplicatesReturnsNoContentWithoutDownstreamCall(t *testing.T) {
	var downstreamCalls int
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"jobs":[],"count":0}`))
	}))

	firstReq := batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil),
	})
	firstRec := httptest.NewRecorder()
	handler.ServeHTTP(firstRec, firstReq)
	if firstRec.Code != http.StatusCreated {
		t.Fatalf("first batch status = %d, want %d", firstRec.Code, http.StatusCreated)
	}

	secondReq := batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil),
	})
	secondRec := httptest.NewRecorder()
	handler.ServeHTTP(secondRec, secondReq)

	if downstreamCalls != 1 {
		t.Errorf("downstream calls = %d, want 1: an all-duplicate batch must not be forwarded", downstreamCalls)
	}
	if secondRec.Code != http.StatusNoContent {
		t.Errorf("all-duplicate batch status = %d, want %d", secondRec.Code, http.StatusNoContent)
	}
	if got := secondRec.Header().Get(HeaderBatchDuplicateCount); got != "1" {
		t.Errorf("%s = %q, want %q", HeaderBatchDuplicateCount, got, "1")
	}
}

// TestCloudEventInterceptor_BatchReturns503WhenDeduplicatorAtCapacity proves
// finding CEB-046 on the batch path: if a bounded Deduplicator refuses a
// reservation mid-batch, the whole batch aborts with a bounded JSON 503 and
// nothing is forwarded downstream, so a subset is never enqueued without
// idempotency protection.
func TestCloudEventInterceptor_BatchReturns503WhenDeduplicatorAtCapacity(t *testing.T) {
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("downstream batch handler must not be called when the Deduplicator is at capacity")
	}), WithDeduplicator(alwaysAtCapacityDeduplicator{}))

	req := batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil),
		batchCloudEvent("ce_2", "com.test.event.b", "https://example.com", nil),
	})
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusServiceUnavailable)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("503 body is not valid JSON: %v (body=%q)", err, rec.Body.String())
	}
	if body["error"] == "" {
		t.Errorf("503 JSON body missing bounded error message: %q", rec.Body.String())
	}
}

// TestCloudEventInterceptor_BatchFlushedSuccessCommitsReservations proves
// finding CEB-047 on the batch path: when the downstream handler flushes a
// final 2xx response, batch reservations are committed, so an identical later
// batch is skipped as an all-duplicate no-op.
func TestCloudEventInterceptor_BatchFlushedSuccessCommitsReservations(t *testing.T) {
	var downstreamCalls int
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"jobs":[],"count":0}`))
		w.(http.Flusher).Flush()
	}))

	first := newFlushableResponseWriter()
	handler.ServeHTTP(first, batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil),
	}))
	if got := first.finalCode(); got != http.StatusCreated {
		t.Fatalf("first status = %d, want %d", got, http.StatusCreated)
	}

	second := newFlushableResponseWriter()
	handler.ServeHTTP(second, batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil),
	}))

	if downstreamCalls != 1 {
		t.Errorf("downstream calls = %d, want 1: a flushed 2xx batch must commit reservations so a duplicate batch is skipped", downstreamCalls)
	}
	if got := second.finalCode(); got != http.StatusNoContent {
		t.Errorf("all-duplicate batch status = %d, want %d", got, http.StatusNoContent)
	}
	if got := second.finalHeader().Get(HeaderBatchDuplicateCount); got != "1" {
		t.Errorf("%s = %q, want %q", HeaderBatchDuplicateCount, got, "1")
	}
}

// TestCloudEventInterceptor_BatchFlushWithoutFinalStatusReleasesReservations
// proves CEB-047's no-final-status rule on the batch path: a bare Flush sends
// an implicit 200 but releases reservations, allowing an identical retry.
func TestCloudEventInterceptor_BatchFlushWithoutFinalStatusReleasesReservations(t *testing.T) {
	var downstreamCalls int
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		w.(http.Flusher).Flush()
	}))

	first := newFlushableResponseWriter()
	handler.ServeHTTP(first, batchRequest(t, []any{
		batchCloudEvent("ce_bare_flush", "com.test.event.a", "https://example.com", nil),
	}))
	if got := first.finalCode(); got != http.StatusOK {
		t.Fatalf("first status = %d, want implicit %d", got, http.StatusOK)
	}

	second := newFlushableResponseWriter()
	handler.ServeHTTP(second, batchRequest(t, []any{
		batchCloudEvent("ce_bare_flush", "com.test.event.a", "https://example.com", nil),
	}))

	if downstreamCalls != 2 {
		t.Errorf("downstream calls = %d, want 2: a batch Flush without a previously observed final status must release reservations", downstreamCalls)
	}
	if got := second.finalHeader().Get(HeaderBatchDuplicateCount); got != "" {
		t.Errorf("%s = %q, want empty on admitted retry", HeaderBatchDuplicateCount, got)
	}
}

func TestCloudEventInterceptor_BatchNormalReturnImplicitOKCommitsReservations(t *testing.T) {
	var downstreamCalls int
	handler := batchInterceptor(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		downstreamCalls++
	}))

	first := httptest.NewRecorder()
	handler.ServeHTTP(first, batchRequest(t, []any{
		batchCloudEvent("ce_implicit_ok", "com.test.event.a", "https://example.com", nil),
	}))
	if first.Code != http.StatusOK {
		t.Fatalf("first status = %d, want implicit %d", first.Code, http.StatusOK)
	}

	second := httptest.NewRecorder()
	handler.ServeHTTP(second, batchRequest(t, []any{
		batchCloudEvent("ce_implicit_ok", "com.test.event.a", "https://example.com", nil),
	}))

	if downstreamCalls != 1 {
		t.Errorf("downstream calls = %d, want 1: a normal implicit-200 batch return must commit reservations", downstreamCalls)
	}
	if second.Code != http.StatusNoContent {
		t.Errorf("all-duplicate batch status = %d, want %d", second.Code, http.StatusNoContent)
	}
	if got := second.Header().Get(HeaderBatchDuplicateCount); got != "1" {
		t.Errorf("%s = %q, want %q", HeaderBatchDuplicateCount, got, "1")
	}
}

func TestCloudEventInterceptor_BatchPanicReleasesReservations(t *testing.T) {
	var downstreamCalls int
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		if downstreamCalls == 1 {
			panic("downstream batch failure")
		}
		w.WriteHeader(http.StatusCreated)
	}))
	event := []any{
		batchCloudEvent("ce_batch_panic", "com.test.event.a", "https://example.com", nil),
	}

	func() {
		defer func() {
			if recovered := recover(); recovered == nil {
				t.Fatal("first downstream batch call did not panic")
			}
		}()
		handler.ServeHTTP(httptest.NewRecorder(), batchRequest(t, event))
	}()

	second := httptest.NewRecorder()
	handler.ServeHTTP(second, batchRequest(t, event))
	if downstreamCalls != 2 {
		t.Fatalf("downstream calls = %d, want 2: panic must release batch reservations for retry", downstreamCalls)
	}
	if second.Code != http.StatusCreated {
		t.Errorf("retry batch status = %d, want %d", second.Code, http.StatusCreated)
	}
}

// TestCloudEventInterceptor_BatchHijackReleasesReservations proves finding
// CEB-047's takeover half on the batch path: a hijacked batch response is a
// protocol takeover, so reservations are released and an identical batch is
// admitted again on retry.
func TestCloudEventInterceptor_BatchHijackReleasesReservations(t *testing.T) {
	var downstreamCalls int
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Fatalf("hijack: %v", err)
		}
		_ = conn.Close()
	}))

	first := newHijackableResponseWriter()
	handler.ServeHTTP(first, batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil),
	}))
	if !first.hijacked {
		t.Fatal("expected the first batch to hijack")
	}

	second := newHijackableResponseWriter()
	handler.ServeHTTP(second, batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil),
	}))

	if downstreamCalls != 2 {
		t.Errorf("downstream calls = %d, want 2: a hijacked batch must release reservations so a retry is admitted", downstreamCalls)
	}
	if !second.hijacked {
		t.Error("expected the retry batch to reach downstream and hijack again")
	}
}

func TestCloudEventInterceptor_BatchSwitchingProtocolsReleasesReservations(t *testing.T) {
	var downstreamCalls int
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		w.WriteHeader(http.StatusSwitchingProtocols)
	}))
	event := []any{
		batchCloudEvent("ce_batch_switching_protocols", "com.test.event.a", "https://example.com", nil),
	}

	for i := 0; i < 2; i++ {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, batchRequest(t, event))
		if rec.Code != http.StatusSwitchingProtocols {
			t.Fatalf("call %d status = %d, want %d", i, rec.Code, http.StatusSwitchingProtocols)
		}
		if got := rec.Header().Get(HeaderBatchDuplicateCount); got != "" {
			t.Fatalf("call %d %s = %q, want empty on admitted retry", i, HeaderBatchDuplicateCount, got)
		}
	}
	if downstreamCalls != 2 {
		t.Fatalf("downstream calls = %d, want 2: batch 101 protocol takeover must release reservations", downstreamCalls)
	}
}

func TestCloudEventInterceptor_BatchObservedSuccessThenHijackReleasesReservations(t *testing.T) {
	var downstreamCalls int
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		w.WriteHeader(http.StatusOK)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Fatalf("hijack: %v", err)
		}
		_ = conn.Close()
	}))
	event := []any{
		batchCloudEvent("ce_batch_observed_success_hijack", "com.test.event.a", "https://example.com", nil),
	}

	for i := 0; i < 2; i++ {
		writer := newHijackableResponseWriter()
		handler.ServeHTTP(writer, batchRequest(t, event))
		if !writer.hijacked {
			t.Fatalf("call %d did not hijack", i)
		}
		if got := writer.finalCode(); got != http.StatusOK {
			t.Fatalf("call %d status = %d, want %d", i, got, http.StatusOK)
		}
		if got := writer.finalHeader().Get(HeaderBatchDuplicateCount); got != "" {
			t.Fatalf("call %d %s = %q, want empty on admitted retry", i, HeaderBatchDuplicateCount, got)
		}
	}
	if downstreamCalls != 2 {
		t.Fatalf("downstream calls = %d, want 2: batch hijack must override an observed 2xx and release reservations", downstreamCalls)
	}
}

func TestCloudEventInterceptor_BatchWithinBatchRepeatedIDRecordsInFlightFailure(t *testing.T) {
	var receivedBody map[string]any
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&receivedBody); err != nil {
			t.Fatalf("decode rewritten batch body: %v", err)
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"jobs":[],"count":0}`))
	}))

	// The exact same (source, id) pair appears twice within one batch
	// request: only the first occurrence may be forwarded.
	req := batchRequest(t, []any{
		batchCloudEvent("ce_repeat", "com.test.event.a", "https://example.com", nil),
		batchCloudEvent("ce_repeat", "com.test.event.a", "https://example.com", nil),
	})
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
	jobs, ok := receivedBody["jobs"].([]any)
	if !ok || len(jobs) != 1 {
		t.Fatalf("jobs = %#v, want exactly 1 forwarded job", receivedBody["jobs"])
	}
	if got := rec.Header().Get(HeaderBatchDuplicateCount); got != "" {
		t.Errorf("%s = %q, want unset: the second entry is in-flight, not committed", HeaderBatchDuplicateCount, got)
	}
	if got := rec.Header().Get(HeaderBatchFailureCount); got != "1" {
		t.Errorf("%s = %q, want %q", HeaderBatchFailureCount, got, "1")
	}
	encoded := rec.Header().Get(HeaderBatchFailures)
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("%s is not valid base64: %v", HeaderBatchFailures, err)
	}
	var failures []batchEventFailure
	if err := json.Unmarshal(decoded, &failures); err != nil {
		t.Fatalf("%s does not decode to valid JSON: %v", HeaderBatchFailures, err)
	}
	if len(failures) != 1 || failures[0].Index != 1 || failures[0].Kind != "in_flight" {
		t.Fatalf("failures = %#v, want exactly one in_flight entry at index 1", failures)
	}
}

func TestCloudEventInterceptor_BatchOnlyInFlightEntriesReturnRetryable503(t *testing.T) {
	handler := batchInterceptor(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("downstream batch handler must not be called when all entries are in flight")
	}), WithDeduplicator(alwaysInFlightDeduplicator{}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, batchRequest(t, []any{
		batchCloudEvent("ce_in_flight", "com.test.event.a", "https://example.com", nil),
	}))

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusServiceUnavailable)
	}
	if got := rec.Header().Get("Retry-After"); got != strconv.Itoa(deduplicationRetryAfterSeconds) {
		t.Errorf("Retry-After = %q, want %d", got, deduplicationRetryAfterSeconds)
	}
	if got := rec.Header().Get(HeaderBatchFailureCount); got != "1" {
		t.Errorf("%s = %q, want %q", HeaderBatchFailureCount, got, "1")
	}
	encoded := rec.Header().Get(HeaderBatchFailures)
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatalf("%s is not valid base64: %v", HeaderBatchFailures, err)
	}
	var failures []batchEventFailure
	if err := json.Unmarshal(decoded, &failures); err != nil {
		t.Fatalf("%s does not decode to valid JSON: %v", HeaderBatchFailures, err)
	}
	if len(failures) != 1 || failures[0].Kind != "in_flight" || failures[0].Error != deduplicatorInFlightMessage {
		t.Errorf("failures = %#v, want one bounded in-flight failure", failures)
	}
}

func TestCloudEventInterceptor_BatchDuplicateAndConversionFailureHeadersAreIndependent(t *testing.T) {
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"jobs":[],"count":0}`))
	}))

	firstReq := batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil),
	})
	firstRec := httptest.NewRecorder()
	handler.ServeHTTP(firstRec, firstReq)
	if firstRec.Code != http.StatusCreated {
		t.Fatalf("first batch status = %d, want %d", firstRec.Code, http.StatusCreated)
	}

	// Second batch mixes: a duplicate (ce_1), an unresolvable type (ce_2,
	// a conversion failure), and a genuinely new valid event (ce_3).
	secondReq := batchRequest(t, []any{
		batchCloudEvent("ce_1", "com.test.event.a", "https://example.com", nil),
		batchCloudEvent("ce_2", "com.unknown.type", "https://example.com", nil),
		batchCloudEvent("ce_3", "com.test.event.c", "https://example.com", nil),
	})
	secondRec := httptest.NewRecorder()
	handler.ServeHTTP(secondRec, secondReq)

	if secondRec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d", secondRec.Code, http.StatusCreated)
	}
	if got := secondRec.Header().Get(HeaderBatchDuplicateCount); got != "1" {
		t.Errorf("%s = %q, want %q", HeaderBatchDuplicateCount, got, "1")
	}
	if got := secondRec.Header().Get(HeaderBatchFailureCount); got != "1" {
		t.Errorf("%s = %q, want %q", HeaderBatchFailureCount, got, "1")
	}
}

func TestCloudEventInterceptor_BatchValidatesBeforeDeduplication(t *testing.T) {
	var downstreamCalls int
	handler := batchInterceptor(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"jobs":[],"count":0}`))
	}))

	committed := batchCloudEvent("ce_validate_first", "com.test.event.a", "https://example.com", nil)
	firstRec := httptest.NewRecorder()
	handler.ServeHTTP(firstRec, batchRequest(t, []any{committed}))
	if firstRec.Code != http.StatusCreated {
		t.Fatalf("first batch status = %d, want %d", firstRec.Code, http.StatusCreated)
	}

	invalid := batchCloudEvent("ce_validate_first", "", "https://example.com", nil)
	secondRec := httptest.NewRecorder()
	handler.ServeHTTP(secondRec, batchRequest(t, []any{invalid}))

	if downstreamCalls != 1 {
		t.Errorf("downstream calls = %d, want 1: the invalid retry must not be forwarded", downstreamCalls)
	}
	if secondRec.Code != http.StatusBadRequest {
		t.Fatalf("invalid retry status = %d, want %d", secondRec.Code, http.StatusBadRequest)
	}
	if got := secondRec.Header().Get(HeaderBatchFailureCount); got != "" {
		t.Errorf("%s = %q, want unset for a fully failed batch", HeaderBatchFailureCount, got)
	}
	if got := secondRec.Header().Get(HeaderBatchDuplicateCount); got != "" {
		t.Errorf("%s = %q, want unset: validation must happen before deduplication", HeaderBatchDuplicateCount, got)
	}
	if !strings.Contains(secondRec.Body.String(), "invalid CloudEvent") {
		t.Errorf("body = %q, want an invalid CloudEvent error", secondRec.Body.String())
	}
}
