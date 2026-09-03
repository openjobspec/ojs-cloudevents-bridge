package middleware

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2/event"
	"github.com/openjobspec/ojs-cloudevents-bridge/bridge"
)

// binaryCloudEventRequest builds a CE-015 binary content mode request:
// ce-specversion/ce-id/ce-type/ce-source headers plus, optionally, a
// Content-Type header and a JSON body. Additional header assignments (for
// example ce-subject, ce-time, or extension ce-* headers) are applied by
// extra after the required headers are set, so a test can override or add
// to them.
func binaryCloudEventRequest(t *testing.T, ceType, source, id, contentType string, body []byte, extra func(http.Header)) *http.Request {
	t.Helper()
	req := httptest.NewRequest("POST", "/jobs", bytes.NewReader(body))
	req.Header.Set(headerCESpecVersion, cloudevents.CloudEventsVersionV1)
	req.Header.Set(headerCEID, id)
	req.Header.Set(headerCEType, ceType)
	req.Header.Set(headerCESource, source)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if extra != nil {
		extra(req.Header)
	}
	return req
}

func TestCloudEventInterceptor_BinaryModeExactRequestConvertsAndForwards(t *testing.T) {
	var receivedBody map[string]any
	var receivedContentType string
	handler := interceptorForType("com.stripe.charge.succeeded", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedContentType = r.Header.Get("Content-Type")
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read forwarded body: %v", err)
		}
		if err := json.Unmarshal(body, &receivedBody); err != nil {
			t.Fatalf("unmarshal forwarded body: %v", err)
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_1","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z","enqueued_at":"2026-08-03T06:30:02.123456789Z"}`))
	}))

	body := []byte(`{"amount":2000,"currency":"usd"}`)
	req := binaryCloudEventRequest(t, "com.stripe.charge.succeeded", "https://api.stripe.com/v1", "ce_bin_1", "application/json", body, nil)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
	if receivedContentType != contentTypeJSON {
		t.Errorf("forwarded Content-Type = %q, want %q", receivedContentType, contentTypeJSON)
	}
	if receivedBody["type"] != "test.process" {
		t.Errorf("forwarded type = %v, want test.process", receivedBody["type"])
	}
	meta, ok := receivedBody["meta"].(map[string]any)
	if !ok {
		t.Fatal("expected meta in forwarded body")
	}
	if meta["trigger_event_id"] != "ce_bin_1" {
		t.Errorf("trigger_event_id = %v, want ce_bin_1", meta["trigger_event_id"])
	}
	if meta["trigger_source"] != "https://api.stripe.com/v1" {
		t.Errorf("trigger_source = %v, want https://api.stripe.com/v1", meta["trigger_source"])
	}
	args, ok := receivedBody["args"].([]any)
	if !ok || len(args) != 1 {
		t.Fatalf("args = %#v, want a single-element array", receivedBody["args"])
	}
	argData, ok := args[0].(map[string]any)
	if !ok {
		t.Fatalf("args[0] = %#v, want an object", args[0])
	}
	if argData["currency"] != "usd" {
		t.Errorf("args[0].currency = %v, want usd", argData["currency"])
	}

	// The response is still transformed into a lifecycle CloudEvent exactly
	// like a structured-mode request would produce, proving the binary path
	// reuses the same response pipeline.
	if ct := rec.Header().Get("Content-Type"); ct != contentTypeCE {
		t.Errorf("response Content-Type = %q, want %q", ct, contentTypeCE)
	}
}

func TestCloudEventInterceptor_BinaryModeIndependentOfContentType(t *testing.T) {
	tests := []struct {
		name        string
		contentType string
	}{
		{name: "no content-type header", contentType: ""},
		{name: "plain OJS JSON content-type", contentType: "application/json"},
		{name: "arbitrary content-type", contentType: "text/plain"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var called bool
			handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				called = true
				w.WriteHeader(http.StatusCreated)
			}))

			req := binaryCloudEventRequest(t, "com.test.event", "https://example.com", "ce_bin_ct", tt.contentType, []byte(`{"k":"v"}`), nil)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if !called {
				t.Fatal("expected the binary-mode request to be detected and forwarded regardless of Content-Type")
			}
			if rec.Code != http.StatusCreated {
				t.Errorf("status = %d, want %d", rec.Code, http.StatusCreated)
			}
		})
	}
}

func TestCloudEventInterceptor_BinaryModeStructuredContentTypeTakesPrecedence(t *testing.T) {
	// A request declaring the structured-mode Content-Type is handled as
	// structured mode even if it also happens to carry ce-* headers: the
	// dispatch switch checks structured/batch content types before binary
	// detection.
	var receivedBody map[string]any
	handler := interceptorForType("com.structured.wins", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&receivedBody)
		w.WriteHeader(http.StatusCreated)
	}))

	cePayload := map[string]any{
		"specversion":     "1.0",
		"id":              "ce_structured",
		"type":            "com.structured.wins",
		"source":          "https://structured.example.com",
		"datacontenttype": "application/json",
		"data":            map[string]any{"k": "structured"},
	}
	body, _ := json.Marshal(cePayload)
	req := httptest.NewRequest("POST", "/jobs", bytes.NewReader(body))
	req.Header.Set("Content-Type", contentTypeCE)
	// Contradictory/stale binary headers describing a different event must
	// be ignored once structured mode is selected.
	req.Header.Set(headerCESpecVersion, cloudevents.CloudEventsVersionV1)
	req.Header.Set(headerCEID, "ce_binary_ignored")
	req.Header.Set(headerCEType, "com.binary.ignored")
	req.Header.Set(headerCESource, "https://binary.example.com")

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
	meta, ok := receivedBody["meta"].(map[string]any)
	if !ok {
		t.Fatal("expected meta in forwarded body")
	}
	if meta["trigger_event_id"] != "ce_structured" {
		t.Errorf("trigger_event_id = %v, want the structured body id ce_structured, not the binary header", meta["trigger_event_id"])
	}
}

func TestCloudEventInterceptor_BinaryModeNoCEHeadersPassesThroughUnmodified(t *testing.T) {
	called := false
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		if ct := r.Header.Get("Content-Type"); ct != "application/json" {
			t.Errorf("Content-Type = %q, want unmodified application/json", ct)
		}
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("POST", "/jobs", bytes.NewReader([]byte(`{"type":"test"}`)))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if !called {
		t.Fatal("expected the next handler to be called for a request with no ce- headers")
	}
	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusOK)
	}
}

func TestCloudEventInterceptor_BinaryModeMissingRequiredHeaderReturns400(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(http.Header)
	}{
		{name: "missing ce-id", mutate: func(h http.Header) { h.Del(headerCEID) }},
		{name: "missing ce-type", mutate: func(h http.Header) { h.Del(headerCEType) }},
		{name: "missing ce-source", mutate: func(h http.Header) { h.Del(headerCESource) }},
		{name: "empty ce-source", mutate: func(h http.Header) { h.Set(headerCESource, "") }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			called := false
			handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				called = true
			}))

			req := binaryCloudEventRequest(t, "com.test.event", "https://example.com", "ce_missing", "application/json", []byte(`{}`), tt.mutate)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if called {
				t.Error("downstream enqueue handler must not be called for an invalid binary CloudEvent")
			}
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want %d", rec.Code, http.StatusBadRequest)
			}
			var errBody map[string]string
			if err := json.Unmarshal(rec.Body.Bytes(), &errBody); err != nil {
				t.Fatalf("error body is not valid JSON: %v", err)
			}
			if errBody["error"] == "" {
				t.Error("expected a non-empty JSON error message")
			}
		})
	}
}

func TestCloudEventInterceptor_BinaryModeUnsupportedSpecVersionReturns400WithoutPanic(t *testing.T) {
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("downstream enqueue handler must not be called for an unsupported spec version")
	}))

	req := binaryCloudEventRequest(t, "com.test.event", "https://example.com", "ce_bad_version", "application/json", []byte(`{}`), func(h http.Header) {
		h.Set(headerCESpecVersion, "0.3")
	})
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
}

func TestCloudEventInterceptor_BinaryModeInvalidTimeHeaderReturns400(t *testing.T) {
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("downstream enqueue handler must not be called for an invalid ce-time header")
	}))

	req := binaryCloudEventRequest(t, "com.test.event", "https://example.com", "ce_bad_time", "application/json", []byte(`{}`), func(h http.Header) {
		h.Set(headerCETime, "not-a-timestamp")
	})
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
}

func TestCloudEventInterceptor_BinaryModeSubjectAndTimeHeadersAreOptionalMetadata(t *testing.T) {
	var receivedBody map[string]any
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&receivedBody)
		w.WriteHeader(http.StatusCreated)
	}))

	const eventTime = "2026-02-15T14:22:00Z"
	req := binaryCloudEventRequest(t, "com.test.event", "https://example.com", "ce_subject_time", "application/json", []byte(`{}`), func(h http.Header) {
		h.Set(headerCESubject, "ch_3abc123")
		h.Set(headerCETime, eventTime)
	})
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
	meta, ok := receivedBody["meta"].(map[string]any)
	if !ok {
		t.Fatal("expected meta in forwarded body")
	}
	if meta["trigger_subject"] != "ch_3abc123" {
		t.Errorf("trigger_subject = %v, want ch_3abc123", meta["trigger_subject"])
	}
	gotTime, ok := meta["trigger_time"].(string)
	if !ok {
		t.Fatal("expected a string trigger_time")
	}
	parsed, err := time.Parse(time.RFC3339Nano, gotTime)
	if err != nil {
		t.Fatalf("trigger_time %q did not parse: %v", gotTime, err)
	}
	if !parsed.Equal(time.Date(2026, time.February, 15, 14, 22, 0, 0, time.UTC)) {
		t.Errorf("trigger_time = %v, want 2026-02-15T14:22:00Z", parsed)
	}
}

func TestCloudEventInterceptor_BinaryModePreservesLargeJSONInteger(t *testing.T) {
	var receivedBody map[string]any
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read forwarded body: %v", err)
		}
		if !strings.Contains(string(body), "9007199254740993") {
			t.Errorf("forwarded body = %s, want the exact large integer preserved without float rounding", body)
		}
		if err := json.Unmarshal(body, &receivedBody); err != nil {
			t.Fatalf("unmarshal forwarded body: %v", err)
		}
		w.WriteHeader(http.StatusCreated)
	}))

	req := binaryCloudEventRequest(
		t, "com.test.event", "https://example.com", "ce_numeric", "application/json",
		[]byte(`{"account_id":9007199254740993}`), nil,
	)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
}

func TestCloudEventInterceptor_BinaryModeBodyExactlyAtMaxBodyBytesIsAccepted(t *testing.T) {
	const limit = 64
	called := false
	handler := CloudEventInterceptor(
		WithBridgeOptions(bridge.WithTypeMap(map[string]string{"com.test.event": "test.process"})),
		WithMaxBodyBytes(limit),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusCreated)
	}))

	padding := strings.Repeat("a", limit-len(`{"k":""}`))
	body := []byte(`{"k":"` + padding + `"}`)
	if len(body) != limit {
		t.Fatalf("test setup: body length = %d, want exactly %d", len(body), limit)
	}

	req := binaryCloudEventRequest(t, "com.test.event", "https://example.com", "ce_bin_limit", "application/json", body, nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if !called {
		t.Fatal("expected the downstream handler to be called for a body exactly at the configured limit")
	}
	if rec.Code != http.StatusCreated {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
}

func TestCloudEventInterceptor_BinaryModeBodyExceedingMaxBodyBytesReturns413(t *testing.T) {
	const limit = 64
	handler := CloudEventInterceptor(
		WithBridgeOptions(bridge.WithTypeMap(map[string]string{"com.test.event": "test.process"})),
		WithMaxBodyBytes(limit),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("downstream handler must not be called when the body exceeds the configured limit")
	}))

	padding := strings.Repeat("a", limit-len(`{"k":""}`)+1)
	body := []byte(`{"k":"` + padding + `"}`)
	if len(body) <= limit {
		t.Fatalf("test setup: body length = %d, want more than %d", len(body), limit)
	}

	req := binaryCloudEventRequest(t, "com.test.event", "https://example.com", "ce_bin_over_limit", "application/json", body, nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusRequestEntityTooLarge)
	}
}

func TestCloudEventInterceptor_BinaryModeFilteredEventReturnsNoContentWithoutEnqueue(t *testing.T) {
	downstreamCalled := false
	handler := CloudEventInterceptor(
		WithBridgeOptions(
			bridge.WithTypeMap(map[string]string{"com.test.event": "test.process"}),
			bridge.WithAllowedTypes("com.other.event"),
		),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalled = true
	}))

	req := binaryCloudEventRequest(t, "com.test.event", "https://example.com", "ce_bin_filtered", "application/json", []byte(`{}`), nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if downstreamCalled {
		t.Error("downstream enqueue handler was called for a filtered binary-mode CloudEvent")
	}
	if rec.Code != http.StatusNoContent {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusNoContent)
	}
	if got := rec.Header().Get(HeaderDuplicateEvent); got != "" {
		t.Errorf("%s = %q, want unset for a type-filtered (not duplicate) event", HeaderDuplicateEvent, got)
	}
}

func TestCloudEventInterceptor_BinaryModeDuplicateReturns204WithHeader(t *testing.T) {
	var downstreamCalls int
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_bin_dup","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"}`))
	}))

	first := httptest.NewRecorder()
	handler.ServeHTTP(first, binaryCloudEventRequest(t, "com.test.event", "https://example.com", "ce_bin_duplicate", "application/json", []byte(`{}`), nil))
	if first.Code != http.StatusCreated {
		t.Fatalf("first status = %d, want %d", first.Code, http.StatusCreated)
	}

	second := httptest.NewRecorder()
	handler.ServeHTTP(second, binaryCloudEventRequest(t, "com.test.event", "https://example.com", "ce_bin_duplicate", "application/json", []byte(`{}`), nil))

	if downstreamCalls != 1 {
		t.Errorf("downstream calls = %d, want 1: a committed binary-mode duplicate must not be forwarded again", downstreamCalls)
	}
	if second.Code != http.StatusNoContent {
		t.Errorf("duplicate status = %d, want %d", second.Code, http.StatusNoContent)
	}
	if got := second.Header().Get(HeaderDuplicateEvent); got != "true" {
		t.Errorf("%s = %q, want %q", HeaderDuplicateEvent, got, "true")
	}
}

func TestCloudEventInterceptor_BinaryModeFailedDownstreamReleasesReservationForRetry(t *testing.T) {
	var downstreamCalls int
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		if downstreamCalls == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_bin_retry","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"}`))
	}))

	first := httptest.NewRecorder()
	handler.ServeHTTP(first, binaryCloudEventRequest(t, "com.test.event", "https://example.com", "ce_bin_retry", "application/json", []byte(`{}`), nil))
	if first.Code != http.StatusInternalServerError {
		t.Fatalf("first status = %d, want %d", first.Code, http.StatusInternalServerError)
	}

	second := httptest.NewRecorder()
	handler.ServeHTTP(second, binaryCloudEventRequest(t, "com.test.event", "https://example.com", "ce_bin_retry", "application/json", []byte(`{}`), nil))

	if downstreamCalls != 2 {
		t.Fatalf("downstream calls = %d, want 2: a failed binary-mode attempt must release its CE-012 reservation", downstreamCalls)
	}
	if second.Code != http.StatusCreated {
		t.Errorf("retried status = %d, want %d", second.Code, http.StatusCreated)
	}
}

// --- binaryCloudEventFromHeaders unit tests ---

func TestBinaryCloudEventFromHeaders_ExactAttributesAndData(t *testing.T) {
	header := http.Header{}
	header.Set(headerCESpecVersion, cloudevents.CloudEventsVersionV1)
	header.Set(headerCEID, "ce_unit_1")
	header.Set(headerCEType, "com.example.test")
	header.Set(headerCESource, "https://example.com/source")
	header.Set(headerCESubject, "subject-1")
	header.Set(headerCETime, "2026-02-15T14:22:00.5Z")
	header.Set("Content-Type", "application/json")

	ce, err := binaryCloudEventFromHeaders(header, []byte(`{"a":1}`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ce.ID() != "ce_unit_1" {
		t.Errorf("id = %q, want ce_unit_1", ce.ID())
	}
	if ce.Type() != "com.example.test" {
		t.Errorf("type = %q, want com.example.test", ce.Type())
	}
	if ce.Source() != "https://example.com/source" {
		t.Errorf("source = %q, want https://example.com/source", ce.Source())
	}
	if ce.Subject() != "subject-1" {
		t.Errorf("subject = %q, want subject-1", ce.Subject())
	}
	if !ce.Time().Equal(time.Date(2026, time.February, 15, 14, 22, 0, 500000000, time.UTC)) {
		t.Errorf("time = %v, want 2026-02-15T14:22:00.5Z", ce.Time())
	}
	if ce.DataContentType() != "application/json" {
		t.Errorf("datacontenttype = %q, want application/json", ce.DataContentType())
	}
	if string(ce.Data()) != `{"a":1}` {
		t.Errorf("data = %s, want the raw request body verbatim", ce.Data())
	}
	if err := ce.Validate(); err != nil {
		t.Errorf("expected a valid CloudEvent, got: %v", err)
	}
}

func TestBinaryCloudEventFromHeaders_RejectsCEDataContentType(t *testing.T) {
	header := http.Header{}
	header.Set(headerCESpecVersion, cloudevents.CloudEventsVersionV1)
	header.Set(headerCEID, "ce_unit_2")
	header.Set(headerCEType, "com.example.test")
	header.Set(headerCESource, "https://example.com")
	header.Set(headerCEDataContentType, "application/json")
	header.Set("Content-Type", "text/plain")

	_, err := binaryCloudEventFromHeaders(header, []byte(`{}`))
	if err == nil {
		t.Fatal("expected ce-datacontenttype to be rejected in binary mode")
	}
	if !strings.Contains(err.Error(), headerCEDataContentType) ||
		!strings.Contains(err.Error(), "Content-Type") {
		t.Errorf("error = %q, want header and Content-Type guidance", err)
	}
}

func TestBinaryCloudEventFromHeaders_MapsDecodedDataSchemaCoreAttribute(t *testing.T) {
	header := http.Header{}
	header.Set(headerCESpecVersion, cloudevents.CloudEventsVersionV1)
	header.Set(headerCEID, "ce_dataschema")
	header.Set(headerCEType, "com.example.test")
	header.Set(headerCESource, "https://example.com")
	header.Set(headerCEDataSchema, "https://schemas.example.com/jobs%2Fv1")

	ce, err := binaryCloudEventFromHeaders(header, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := ce.DataSchema(); got != "https://schemas.example.com/jobs/v1" {
		t.Errorf("dataschema = %q, want decoded core attribute", got)
	}
	if _, isExtension := ce.Extensions()["dataschema"]; isExtension {
		t.Errorf("extensions = %#v, dataschema must remain a core attribute", ce.Extensions())
	}
}

func TestBinaryCloudEventFromHeaders_RejectsMalformedDataSchema(t *testing.T) {
	header := http.Header{}
	header.Set(headerCESpecVersion, cloudevents.CloudEventsVersionV1)
	header.Set(headerCEID, "ce_bad_dataschema")
	header.Set(headerCEType, "com.example.test")
	header.Set(headerCESource, "https://example.com")
	header.Set(headerCEDataSchema, "https://schemas.example.com/%zz")

	_, err := binaryCloudEventFromHeaders(header, nil)
	if err == nil {
		t.Fatal("expected malformed ce-dataschema to be rejected")
	}
	if !strings.Contains(err.Error(), headerCEDataSchema) {
		t.Errorf("error = %q, want ce-dataschema context", err)
	}
}

func TestBinaryCloudEventFromHeaders_EmptyBodyLeavesDataUnset(t *testing.T) {
	header := http.Header{}
	header.Set(headerCESpecVersion, cloudevents.CloudEventsVersionV1)
	header.Set(headerCEID, "ce_unit_3")
	header.Set(headerCEType, "com.example.test")
	header.Set(headerCESource, "https://example.com")
	header.Set("Content-Type", "application/json")

	ce, err := binaryCloudEventFromHeaders(header, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(ce.Data()) != 0 {
		t.Errorf("data = %q, want empty for an empty request body", ce.Data())
	}
	// Content-Type is still recorded even without a body, so a later
	// producer publishing this same event knows how to interpret an
	// eventual payload.
	if ce.DataContentType() != "application/json" {
		t.Errorf("datacontenttype = %q, want application/json even with an empty body", ce.DataContentType())
	}
}

func TestBinaryCloudEventFromHeaders_UnsupportedSpecVersionReturnsErrorWithoutPanic(t *testing.T) {
	header := http.Header{}
	header.Set(headerCESpecVersion, "0.3")
	header.Set(headerCEID, "ce_unit_4")
	header.Set(headerCEType, "com.example.test")
	header.Set(headerCESource, "https://example.com")

	_, err := binaryCloudEventFromHeaders(header, nil)
	if err == nil {
		t.Fatal("expected an error for an unsupported spec version")
	}
	if !strings.Contains(err.Error(), "0.3") {
		t.Errorf("error = %q, want it to mention the unsupported value", err)
	}
}

func TestBinaryCloudEventFromHeaders_InvalidTimeHeaderReturnsError(t *testing.T) {
	header := http.Header{}
	header.Set(headerCESpecVersion, cloudevents.CloudEventsVersionV1)
	header.Set(headerCEID, "ce_unit_5")
	header.Set(headerCEType, "com.example.test")
	header.Set(headerCESource, "https://example.com")
	header.Set(headerCETime, "not-a-valid-timestamp")

	_, err := binaryCloudEventFromHeaders(header, nil)
	if err == nil {
		t.Fatal("expected an error for an invalid ce-time header")
	}
}

func TestBinaryCloudEventFromHeaders_ExtensionHeadersBecomeLowercaseExtensions(t *testing.T) {
	header := http.Header{}
	header.Set(headerCESpecVersion, cloudevents.CloudEventsVersionV1)
	header.Set(headerCEID, "ce_unit_6")
	header.Set(headerCEType, "com.example.test")
	header.Set(headerCESource, "https://example.com")
	header.Set("Ce-Traceparent", "00-trace-01")
	header.Set("Ce-Comexampleextension1", "value1")

	ce, err := binaryCloudEventFromHeaders(header, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	extensions := ce.Extensions()
	if got := extensions["traceparent"]; got != "00-trace-01" {
		t.Errorf("extensions[traceparent] = %v, want 00-trace-01", got)
	}
	if got := extensions["comexampleextension1"]; got != "value1" {
		t.Errorf("extensions[comexampleextension1] = %v, want value1", got)
	}
	if err := ce.Validate(); err != nil {
		t.Errorf("expected a valid CloudEvent, got: %v", err)
	}
}

func TestBinaryCloudEventFromHeaders_CoreAttributeHeadersAreNotExtensions(t *testing.T) {
	header := http.Header{}
	header.Set(headerCESpecVersion, cloudevents.CloudEventsVersionV1)
	header.Set(headerCEID, "ce_unit_7")
	header.Set(headerCEType, "com.example.test")
	header.Set(headerCESource, "https://example.com")
	header.Set(headerCESubject, "subject-1")
	header.Set(headerCETime, "2026-02-15T14:22:00Z")
	header.Set(headerCEDataSchema, "https://schemas.example.com/jobs")

	ce, err := binaryCloudEventFromHeaders(header, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(ce.Extensions()) != 0 {
		t.Errorf("extensions = %#v, want none: every header here is a core context attribute", ce.Extensions())
	}
}

func TestIsBinaryCloudEventRequest(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(http.Header)
		want   bool
	}{
		{
			name:   "specversion present",
			mutate: func(h http.Header) { h.Set(headerCESpecVersion, "1.0") },
			want:   true,
		},
		{
			name:   "specversion present but other attributes absent",
			mutate: func(h http.Header) { h.Set(headerCESpecVersion, "1.0") },
			want:   true,
		},
		{
			name:   "no ce- headers at all",
			mutate: func(h http.Header) {},
			want:   false,
		},
		{
			name:   "empty specversion value",
			mutate: func(h http.Header) { h.Set(headerCESpecVersion, "") },
			want:   false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			header := http.Header{}
			tt.mutate(header)
			if got := isBinaryCloudEventRequest(header); got != tt.want {
				t.Errorf("isBinaryCloudEventRequest() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestBinaryExtensionHeaderName(t *testing.T) {
	tests := []struct {
		header    string
		wantName  string
		wantMatch bool
	}{
		{header: "Ce-Traceparent", wantName: "traceparent", wantMatch: true},
		{header: "ce-traceparent", wantName: "traceparent", wantMatch: true},
		{header: "Ce-My-Custom-Ext", wantName: "mycustomext", wantMatch: true},
		{header: headerCESpecVersion, wantMatch: false},
		{header: headerCEID, wantMatch: false},
		{header: headerCEType, wantMatch: false},
		{header: headerCESource, wantMatch: false},
		{header: headerCESubject, wantMatch: false},
		{header: headerCETime, wantMatch: false},
		{header: headerCEDataSchema, wantMatch: false},
		{header: headerCEDataContentType, wantMatch: false},
		{header: "Content-Type", wantMatch: false},
		{header: "X-Other-Header", wantMatch: false},
		{header: "Ce-", wantMatch: false},
	}
	for _, tt := range tests {
		t.Run(tt.header, func(t *testing.T) {
			gotName, gotMatch := binaryExtensionHeaderName(tt.header)
			if gotMatch != tt.wantMatch {
				t.Fatalf("binaryExtensionHeaderName(%q) match = %v, want %v", tt.header, gotMatch, tt.wantMatch)
			}
			if gotMatch && gotName != tt.wantName {
				t.Errorf("binaryExtensionHeaderName(%q) = %q, want %q", tt.header, gotName, tt.wantName)
			}
		})
	}
}

// --- CEB-048: binary header value canonicalization ---

// TestBinaryCloudEventFromHeaders_DecodesQuotedStringThenPercentEncoding
// proves finding CEB-048's decode order: a value is first unescaped as an
// RFC 7230 double-quoted string, then percent-decoded exactly once, so both
// steps compose without double-decoding.
func TestBinaryCloudEventFromHeaders_DecodesQuotedStringThenPercentEncoding(t *testing.T) {
	header := http.Header{}
	header.Set(headerCESpecVersion, cloudevents.CloudEventsVersionV1)
	header.Set(headerCEID, "evt-%31") // %31 = '1' -> "evt-1"
	header.Set(headerCEType, "com.test.event")
	header.Set(headerCESource, `"https://example.com/svc"`) // plain quoted-string -> https://example.com/svc
	// Subject is a plain string attribute (not re-normalized as a URI), so
	// it exercises both decode steps in sequence: an escaped double quote in
	// the quoted-string, then a percent escape.
	header.Set(headerCESubject, `"a\"b%2Fc"`) // -> a"b/c

	ce, err := binaryCloudEventFromHeaders(header, nil)
	if err != nil {
		t.Fatalf("binaryCloudEventFromHeaders: %v", err)
	}
	if ce.ID() != "evt-1" {
		t.Errorf("id = %q, want evt-1", ce.ID())
	}
	if want := "https://example.com/svc"; ce.Source() != want {
		t.Errorf("source = %q, want %q", ce.Source(), want)
	}
	if want := `a"b/c`; ce.Subject() != want {
		t.Errorf("subject = %q, want %q", ce.Subject(), want)
	}
}

// TestCloudEventInterceptor_BinaryModeEncodedAttributesShareDeduplicationKey
// proves finding CEB-048's equivalence/bypass property: the plain and two
// distinct percent-encodings of one (source, id) occurrence all resolve to
// the same decoded CE-012 key, so no encoding variation can slip a duplicate
// past deduplication.
func TestCloudEventInterceptor_BinaryModeEncodedAttributesShareDeduplicationKey(t *testing.T) {
	var downstreamCalls int
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_eq","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"}`))
	}))

	keys := []struct {
		source string
		id     string
	}{
		{source: "https://example.com/svc", id: "evt-eq"},     // plain
		{source: "https://example.com/%73vc", id: "evt-%65q"}, // encoded source and id
		{source: "https://example.com/s%76c", id: "evt-e%71"}, // different encodings, same values
	}
	statuses := make([]int, 0, len(keys))
	for _, key := range keys {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, binaryCloudEventRequest(t, "com.test.event", key.source, key.id, "application/json", []byte(`{"k":"v"}`), nil))
		statuses = append(statuses, rec.Code)
	}

	if downstreamCalls != 1 {
		t.Errorf("downstream calls = %d, want 1: all encodings of one occurrence must share a CE-012 key", downstreamCalls)
	}
	if statuses[0] != http.StatusCreated {
		t.Errorf("first (plain) status = %d, want %d", statuses[0], http.StatusCreated)
	}
	for i := 1; i < len(statuses); i++ {
		if statuses[i] != http.StatusNoContent {
			t.Errorf("encoding %d status = %d, want %d (duplicate)", i, statuses[i], http.StatusNoContent)
		}
	}
}

// TestCloudEventInterceptor_BinaryModeMalformedEncodingReturns400 proves
// finding CEB-048's rejection half: a malformed quoted-string, an invalid or
// truncated percent escape, or a percent-decoded value that is not valid
// UTF-8 is rejected with a bounded JSON 400 and never forwarded downstream,
// for both core context attributes and extension headers.
func TestCloudEventInterceptor_BinaryModeMalformedEncodingReturns400(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(http.Header)
	}{
		{"truncated percent in source", func(h http.Header) { h.Set(headerCESource, "https://example.com/%2") }},
		{"invalid hex in id", func(h http.Header) { h.Set(headerCEID, "evt-%zz") }},
		{"overlong utf8 in subject", func(h http.Header) { h.Set(headerCESubject, "%C0%A0") }},
		{"unterminated quoted-string in type", func(h http.Header) { h.Set(headerCEType, `"com.test.event`) }},
		{"trailing data after closing quote in source", func(h http.Header) { h.Set(headerCESource, `"https://example.com"x`) }},
		{"malformed percent in extension", func(h http.Header) { h.Set("Ce-Trace", "bad%") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				called = true
			}))
			req := binaryCloudEventRequest(t, "com.test.event", "https://example.com/svc", "evt-1", "application/json", []byte(`{"k":"v"}`), tc.mutate)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want %d (body=%q)", rec.Code, http.StatusBadRequest, rec.Body.String())
			}
			if called {
				t.Error("downstream must not be called for a malformed binary header")
			}
			var body map[string]string
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatalf("400 body is not valid JSON: %v (body=%q)", err, rec.Body.String())
			}
		})
	}
}

// TestPercentDecodeHeaderValue_AcceptsUnnecessaryEncodingAndRejectsInvalidUTF8
// covers the low-level percent decoder directly: unnecessary encoding is
// accepted, while a truncated escape, a non-hex digit, and an overlong UTF-8
// byte sequence are all rejected.
func TestPercentDecodeHeaderValue_AcceptsUnnecessaryEncodingAndRejectsInvalidUTF8(t *testing.T) {
	ok := map[string]string{
		"plain":     "plain",
		"a%20b":     "a b",
		"%41%42":    "AB", // unnecessary encoding of ASCII
		"%E2%82%AC": "€",
	}
	for in, want := range ok {
		got, err := percentDecodeHeaderValue(in)
		if err != nil {
			t.Errorf("percentDecodeHeaderValue(%q) unexpected error: %v", in, err)
			continue
		}
		if got != want {
			t.Errorf("percentDecodeHeaderValue(%q) = %q, want %q", in, got, want)
		}
	}

	for _, in := range []string{"%2", "%zz", "%C0%A0", "a%"} {
		if _, err := percentDecodeHeaderValue(in); err == nil {
			t.Errorf("percentDecodeHeaderValue(%q) = nil error, want rejection", in)
		}
	}
}
