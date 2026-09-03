package middleware

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2/event"
	"github.com/openjobspec/ojs-cloudevents-bridge/bridge"
)

func TestCloudEventInterceptor_PassThrough(t *testing.T) {
	called := false
	const responseBody = `{"ok":true}`
	handler := CloudEventInterceptor()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		if ct := r.Header.Get("Content-Type"); ct != "application/json" {
			t.Errorf("Content-Type = %q, want application/json", ct)
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(responseBody)))
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(responseBody))
	}))

	req := httptest.NewRequest("POST", "/jobs", bytes.NewReader([]byte(`{"type":"test"}`)))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if !called {
		t.Error("next handler was not called")
	}
	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if got := rec.Header().Get("Content-Length"); got != strconv.Itoa(len(responseBody)) {
		t.Errorf("Content-Length = %q, want %d", got, len(responseBody))
	}
	if got := rec.Body.String(); got != responseBody {
		t.Errorf("body = %q, want %q", got, responseBody)
	}
}

func TestCloudEventInterceptor_ConvertsCE(t *testing.T) {
	typeMap := map[string]string{
		"com.stripe.charge.succeeded": "billing.process_charge",
	}
	opts := WithBridgeOptions(bridge.WithTypeMap(typeMap), bridge.WithSource("ojs://test-service/prod"))

	var receivedBody map[string]any
	handler := CloudEventInterceptor(opts)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if ct := r.Header.Get("Content-Type"); ct != "application/json" {
			t.Errorf("Content-Type after conversion = %q, want application/json", ct)
		}
		body, _ := io.ReadAll(r.Body)
		json.Unmarshal(body, &receivedBody)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte(`{"id":"job_123","type":"billing.process_charge","queue":"billing","state":"available","created_at":"2026-08-03T06:30:02.123456789Z","enqueued_at":"2026-08-03T06:30:02.123456789Z"}`))
	}))

	cePayload := map[string]any{
		"specversion":     "1.0",
		"id":              "ce_test_123",
		"type":            "com.stripe.charge.succeeded",
		"source":          "https://api.stripe.com/v1",
		"datacontenttype": "application/json",
		"data": map[string]any{
			"amount":   2000,
			"currency": "usd",
		},
	}
	body, _ := json.Marshal(cePayload)

	req := httptest.NewRequest("POST", "/jobs", bytes.NewReader(body))
	req.Header.Set("Content-Type", contentTypeCE)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if receivedBody == nil {
		t.Fatal("next handler was not called with converted body")
	}
	if receivedBody["type"] != "billing.process_charge" {
		t.Errorf("converted type = %v, want billing.process_charge", receivedBody["type"])
	}
	meta, ok := receivedBody["meta"].(map[string]any)
	if !ok {
		t.Fatal("expected meta in converted body")
	}
	if meta["trigger_event_id"] != "ce_test_123" {
		t.Errorf("trigger_event_id = %v, want ce_test_123", meta["trigger_event_id"])
	}

	// Check response is wrapped as CloudEvent
	if ct := rec.Header().Get("Content-Type"); ct != contentTypeCE {
		t.Errorf("response Content-Type = %q, want %q", ct, contentTypeCE)
	}
}

func TestCloudEventInterceptor_SingleFilteredEventReturnsNoContentWithoutEnqueue(t *testing.T) {
	tests := []struct {
		name string
		opt  bridge.Option
	}{
		{
			name: "WithFilter",
			opt: bridge.WithFilter(func(eventType string) bool {
				return eventType != "org.openjobspec.trigger.email.send"
			}),
		},
		{
			name: "WithAllowedTypes",
			opt:  bridge.WithAllowedTypes("org.openjobspec.trigger.sms.send"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			downstreamCalled := false
			handler := CloudEventInterceptor(
				WithBridgeOptions(tt.opt),
			)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				downstreamCalled = true
				t.Error("downstream enqueue handler must not be called for a filtered CloudEvent")
			}))

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, cloudEventRequest(t, "org.openjobspec.trigger.email.send"))

			if downstreamCalled {
				t.Error("downstream enqueue handler was called")
			}
			if rec.Code != http.StatusNoContent {
				t.Errorf("status = %d, want %d", rec.Code, http.StatusNoContent)
			}
			if rec.Body.Len() != 0 {
				t.Errorf("body = %q, want empty", rec.Body.String())
			}
		})
	}
}

func TestCloudEventInterceptor_SingleInvalidFilteredEventReturnsJSON400(t *testing.T) {
	handler := CloudEventInterceptor(
		WithBridgeOptions(bridge.WithAllowedTypes("org.openjobspec.trigger.sms.send")),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("downstream enqueue handler must not be called for an invalid filtered CloudEvent")
	}))

	payload := map[string]any{
		"specversion": "1.0",
		"id":          "ce_invalid_filtered",
		"type":        "org.openjobspec.trigger.email.send",
	}
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal CloudEvent: %v", err)
	}
	req := httptest.NewRequest("POST", "/jobs", bytes.NewReader(body))
	req.Header.Set("Content-Type", contentTypeCE)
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
	if !strings.Contains(decoded["error"], "invalid CloudEvent") {
		t.Errorf("error = %q, want validation context", decoded["error"])
	}
}

func TestCloudEventInterceptor_InvalidCE(t *testing.T) {
	handler := CloudEventInterceptor()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called for invalid CE")
	}))

	req := httptest.NewRequest("POST", "/jobs", bytes.NewReader([]byte(`{invalid json`)))
	req.Header.Set("Content-Type", contentTypeCE)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
}

func TestCloudEventInterceptor_UnmappableType(t *testing.T) {
	handler := CloudEventInterceptor()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called for unmappable type")
	}))

	cePayload := map[string]any{
		"specversion":     "1.0",
		"id":              "ce_unmappable",
		"type":            "com.unknown.event.type",
		"source":          "https://example.com",
		"datacontenttype": "application/json",
		"data":            map[string]any{},
	}
	body, _ := json.Marshal(cePayload)

	req := httptest.NewRequest("POST", "/jobs", bytes.NewReader(body))
	req.Header.Set("Content-Type", contentTypeCE)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
}

func TestCloudEventInterceptor_UnmappableTypeErrorIsValidJSON(t *testing.T) {
	handler := CloudEventInterceptor()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called for unmappable type")
	}))

	const unknownType = "com.unknown.\"quoted\ncontrol"
	body, err := json.Marshal(map[string]any{
		"specversion": "1.0",
		"id":          "ce_unmappable_json",
		"type":        unknownType,
		"source":      "https://example.com",
		"data":        map[string]any{},
	})
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	req := httptest.NewRequest("POST", "/jobs", bytes.NewReader(body))
	req.Header.Set("Content-Type", contentTypeCE)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
	if !json.Valid(rec.Body.Bytes()) {
		t.Fatalf("error body is not valid JSON: %q", rec.Body.String())
	}
	var response map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode error body: %v", err)
	}
	if got := response["error"]; !strings.Contains(got, "com.unknown.") || !strings.Contains(got, `\ncontrol`) {
		t.Errorf("error = %q, want escaped unknown type context", got)
	}
}

func TestCloudEventInterceptor_DownstreamError(t *testing.T) {
	typeMap := map[string]string{
		"com.test.event": "test.process",
	}
	opts := WithBridgeOptions(bridge.WithTypeMap(typeMap))

	handler := CloudEventInterceptor(opts)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte(`{"error":"backend unavailable"}`))
	}))

	cePayload := map[string]any{
		"specversion":     "1.0",
		"id":              "ce_err_test",
		"type":            "com.test.event",
		"source":          "https://api.test.com",
		"datacontenttype": "application/json",
		"data":            map[string]any{"key": "value"},
	}
	body, _ := json.Marshal(cePayload)

	req := httptest.NewRequest("POST", "/jobs", bytes.NewReader(body))
	req.Header.Set("Content-Type", contentTypeCE)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusInternalServerError)
	}
	// Error responses should NOT be wrapped as CloudEvents
	if ct := rec.Header().Get("Content-Type"); ct == contentTypeCE {
		t.Error("error response should not be wrapped as CloudEvent")
	}
}

func TestCloudEventInterceptor_PreservesContentLength(t *testing.T) {
	typeMap := map[string]string{
		"com.test.event": "test.job",
	}
	opts := WithBridgeOptions(bridge.WithTypeMap(typeMap))

	var capturedLength int64
	handler := CloudEventInterceptor(opts)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedLength = r.ContentLength
		body, _ := io.ReadAll(r.Body)
		if capturedLength != int64(len(body)) {
			// ContentLength should match the actual body
		}
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte(`{"id":"job_456","type":"test.job","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"}`))
	}))

	cePayload := map[string]any{
		"specversion":     "1.0",
		"id":              "ce_length_test",
		"type":            "com.test.event",
		"source":          "https://test.com",
		"datacontenttype": "application/json",
		"data":            map[string]any{"x": 1},
	}
	body, _ := json.Marshal(cePayload)

	req := httptest.NewRequest("POST", "/jobs", bytes.NewReader(body))
	req.Header.Set("Content-Type", contentTypeCE)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if capturedLength <= 0 {
		t.Error("expected positive ContentLength on converted request")
	}
}

func TestCloudEventInterceptor_RemovesStaleRequestRepresentationHeaders(t *testing.T) {
	typeMap := map[string]string{"com.test.event": "test.job"}
	handler := CloudEventInterceptor(
		WithBridgeOptions(bridge.WithTypeMap(typeMap)),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for _, name := range rewrittenRequestRepresentationHeaders {
			if got := r.Header.Get(name); got != "" {
				t.Errorf("%s = %q, want removed after body rewrite", name, got)
			}
		}
		if got := r.Trailer.Get("Content-Digest"); got != "" {
			t.Errorf("Content-Digest trailer = %q, want removed", got)
		}
		if got := r.Header.Get("Trailer"); got != "X-Trace-Trailer" {
			t.Errorf("Trailer = %q, want only X-Trace-Trailer", got)
		}
		if got := r.Trailer.Get("X-Trace-Trailer"); got != "trace-value" {
			t.Errorf("X-Trace-Trailer = %q, want preserved", got)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer token" {
			t.Errorf("Authorization = %q, want preserved", got)
		}
		if got := r.Header.Get("X-Request-ID"); got != "request-123" {
			t.Errorf("X-Request-ID = %q, want preserved", got)
		}
		if got := r.Header.Get("Traceparent"); got != "00-trace-parent" {
			t.Errorf("Traceparent = %q, want preserved", got)
		}
		if got := r.Header.Get("If-Match"); got != `"target-resource-etag"` {
			t.Errorf("If-Match = %q, want target-resource validator preserved", got)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read rewritten body: %v", err)
		}
		if r.ContentLength != int64(len(body)) {
			t.Errorf("ContentLength = %d, want rewritten body length %d", r.ContentLength, len(body))
		}
		w.WriteHeader(http.StatusAccepted)
	}))

	req := cloudEventRequest(t, "com.test.event")
	for _, name := range transformedRepresentationHeaders {
		req.Header.Set(name, "stale-"+strings.ToLower(name))
	}
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("Content-Length", "9999")
	req.Header.Set("Authorization", "Bearer token")
	req.Header.Set("X-Request-ID", "request-123")
	req.Header.Set("Traceparent", "00-trace-parent")
	req.Header.Set("If-Match", `"target-resource-etag"`)
	req.Header.Set("Trailer", "Content-Digest, X-Trace-Trailer")
	req.Trailer = http.Header{
		"Content-Digest":  []string{"sha-256=:stale:"},
		"X-Trace-Trailer": []string{"trace-value"},
	}
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusAccepted)
	}
}

func TestCloudEventInterceptor_EmptyBody(t *testing.T) {
	handler := CloudEventInterceptor()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called for empty CE body")
	}))

	req := httptest.NewRequest("POST", "/jobs", bytes.NewReader([]byte("")))
	req.Header.Set("Content-Type", contentTypeCE)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
}

// --- Content-Type parsing tests (item 3) ---

func TestCloudEventInterceptor_ContentTypeWithParametersIsRecognized(t *testing.T) {
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if ct := r.Header.Get("Content-Type"); ct != contentTypeJSON {
			t.Errorf("Content-Type after conversion = %q, want %q", ct, contentTypeJSON)
		}
		w.WriteHeader(http.StatusCreated)
	}))

	req := cloudEventRequest(t, "com.test.event")
	req.Header.Set("Content-Type", contentTypeCE+"; charset=utf-8")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
}

func TestCloudEventInterceptor_ContentTypeCaseInsensitive(t *testing.T) {
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))

	req := cloudEventRequest(t, "com.test.event")
	req.Header.Set("Content-Type", "Application/CloudEvents+JSON")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
}

func TestCloudEventInterceptor_MalformedContentTypePassesThrough(t *testing.T) {
	called := false
	handler := CloudEventInterceptor()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("POST", "/jobs", bytes.NewReader([]byte(`not a cloudevent`)))
	req.Header.Set("Content-Type", "application/cloudevents+json; =bad")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if !called {
		t.Error("next handler should be called when the Content-Type header is malformed")
	}
	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusOK)
	}
}

func TestCloudEventInterceptor_NonCEContentTypePassesThroughUnmodified(t *testing.T) {
	called := false
	handler := CloudEventInterceptor()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		if ct := r.Header.Get("Content-Type"); ct != "text/plain" {
			t.Errorf("Content-Type = %q, want text/plain", ct)
		}
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest("POST", "/jobs", bytes.NewReader([]byte(`hello`)))
	req.Header.Set("Content-Type", "text/plain")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if !called {
		t.Error("next handler should be called for a non-CloudEvent Content-Type")
	}
}

func TestCloudEventInterceptor_ValidationRejectsMissingID(t *testing.T) {
	handler := CloudEventInterceptor()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called for a CloudEvent missing a required id")
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequestWithID(t, "com.test.event", ""))

	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
}

func TestCloudEventInterceptor_ValidationRejectsMissingSource(t *testing.T) {
	handler := CloudEventInterceptor()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called for a CloudEvent missing a required source")
	}))

	body, err := json.Marshal(map[string]any{
		"specversion": "1.0",
		"id":          "ce_missing_source",
		"type":        "com.test.event",
	})
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	req := httptest.NewRequest("POST", "/jobs", bytes.NewReader(body))
	req.Header.Set("Content-Type", contentTypeCE)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
}

// --- Informational / first-final HTTP semantics (items 6 & 7) ---

func TestCloudEventInterceptor_PreservesFirstWriteHeader(t *testing.T) {
	const responseBody = `{"id":"job_first","type":"test.process","queue":"default"}`
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Downstream", "first")
		w.WriteHeader(http.StatusEarlyHints)
		w.WriteHeader(http.StatusAccepted)
		w.Header().Set("X-Late", "ignored")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(responseBody))
	}))

	writer := newSequencedResponseWriter()
	handler.ServeHTTP(writer, cloudEventRequest(t, "com.test.event"))

	if got := writer.finalCode(); got != http.StatusAccepted {
		t.Errorf("final status = %d, want %d", got, http.StatusAccepted)
	}
	if got := writer.finalHeader().Get("X-Downstream"); got != "first" {
		t.Errorf("X-Downstream = %q, want first", got)
	}
	if got := writer.finalHeader().Get("X-Late"); got != "" {
		t.Errorf("X-Late = %q, want empty because it was set after WriteHeader", got)
	}
	if got := writer.finalHeader().Get("Content-Type"); got == contentTypeCE {
		t.Errorf("Content-Type = %q, status 202 must pass through", got)
	}
	if got := string(writer.body); got != responseBody {
		t.Errorf("body = %q, want unchanged %q", got, responseBody)
	}
}

func TestCloudEventInterceptor_WriteCommitsImplicitOK(t *testing.T) {
	const downstreamBody = `{"id":"job_implicit","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"}`
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusContinue)
		_, _ = w.Write([]byte(downstreamBody))
		w.WriteHeader(http.StatusTeapot)
	}))

	writer := newSequencedResponseWriter()
	handler.ServeHTTP(writer, cloudEventRequest(t, "com.test.event"))

	if got := writer.finalCode(); got != http.StatusOK {
		t.Errorf("final status = %d, want %d", got, http.StatusOK)
	}
	// An implicit 200 OK (Write without a prior WriteHeader) is not
	// transformed: only 201 Created represents a genuine enqueue occurrence
	// (see transformCloudEventResponse), so the original response passes
	// through unchanged even though the recorder still correctly commits it
	// as the final response.
	if got := writer.finalHeader().Get("Content-Type"); got != "" {
		t.Errorf("Content-Type = %q, want unchanged (no transformation for 200 OK)", got)
	}
	if got := string(writer.body); got != downstreamBody {
		t.Errorf("body = %q, want unchanged downstream body %q", got, downstreamBody)
	}
}

func TestCloudEventInterceptor_InformationalResponsesForwardedBeforeFinal(t *testing.T) {
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Response-Stage", "continue")
		w.WriteHeader(http.StatusContinue)
		w.Header().Set("X-Response-Stage", "early-hints")
		w.WriteHeader(http.StatusEarlyHints)
		w.Header().Set("X-Response-Stage", "final")
		w.WriteHeader(http.StatusCreated)
		w.Header().Set("X-Late", "ignored")
		_, _ = w.Write([]byte(`{"id":"job_informational","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z","enqueued_at":"2026-08-03T06:30:02.123456789Z"}`))
	}))

	writer := newSequencedResponseWriter()
	handler.ServeHTTP(writer, cloudEventRequest(t, "com.test.event"))

	// Two informational responses (100, 103) must be forwarded to the
	// underlying writer immediately, each carrying the headers set at the
	// time of its own WriteHeader call, distinct from the final response.
	if got := writer.informationalCodes(); len(got) != 2 || got[0] != http.StatusContinue || got[1] != http.StatusEarlyHints {
		t.Fatalf("informational codes = %v, want [%d %d]", got, http.StatusContinue, http.StatusEarlyHints)
	}
	if got := writer.writes[0].header.Get("X-Response-Stage"); got != "continue" {
		t.Errorf("100 stage header = %q, want continue", got)
	}
	if got := writer.writes[1].header.Get("X-Response-Stage"); got != "early-hints" {
		t.Errorf("103 stage header = %q, want early-hints", got)
	}

	if got := writer.finalCode(); got != http.StatusCreated {
		t.Fatalf("final status = %d, want %d", got, http.StatusCreated)
	}
	if got := writer.finalHeader().Get("X-Response-Stage"); got != "final" {
		t.Errorf("X-Response-Stage = %q, want final", got)
	}
	if got := writer.finalHeader().Get("X-Late"); got != "" {
		t.Errorf("X-Late = %q, want empty because it was set after final WriteHeader", got)
	}
	if got := writer.finalHeader().Get("Content-Type"); got != contentTypeCE {
		t.Errorf("Content-Type = %q, want %q", got, contentTypeCE)
	}

	response := decodeValidCloudEvent(t, writer.body)
	assertJobEnqueuedData(t, response, "test.process", "default")
}

func TestCloudEventInterceptor_101SwitchingProtocolsIsPassthrough(t *testing.T) {
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Upgrade", "websocket")
		w.Header().Set("Connection", "Upgrade")
		w.WriteHeader(http.StatusSwitchingProtocols)
		_, _ = w.Write([]byte("raw-protocol-bytes"))
	}))

	writer := newSequencedResponseWriter()
	handler.ServeHTTP(writer, cloudEventRequest(t, "com.test.event"))

	if len(writer.writes) != 1 {
		t.Fatalf("expected exactly one WriteHeader call for a 101 passthrough, got %d", len(writer.writes))
	}
	if got := writer.finalCode(); got != http.StatusSwitchingProtocols {
		t.Errorf("status = %d, want %d", got, http.StatusSwitchingProtocols)
	}
	if got := writer.finalHeader().Get("Upgrade"); got != "websocket" {
		t.Errorf("Upgrade = %q, want websocket", got)
	}
	// The raw protocol bytes must pass straight through, never transformed
	// into (or wrapped as) a CloudEvent.
	if got := string(writer.body); got != "raw-protocol-bytes" {
		t.Errorf("body = %q, want raw-protocol-bytes", got)
	}
	if ct := writer.finalHeader().Get("Content-Type"); ct == contentTypeCE {
		t.Error("a 101 passthrough response must not be rewritten as a CloudEvent")
	}
}

func TestCloudEventInterceptor_HijackBypassesTransformation(t *testing.T) {
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			t.Fatal("expected the ResponseWriter passed to the handler to support http.Hijacker")
		}
		conn, rw, err := hijacker.Hijack()
		if err != nil {
			t.Fatalf("hijack: %v", err)
		}
		defer conn.Close()
		_, _ = rw.WriteString("raw-upgrade-bytes")
		_ = rw.Flush()
	}))

	writer := newHijackableResponseWriter()
	handler.ServeHTTP(writer, cloudEventRequest(t, "com.test.event"))

	if !writer.hijacked {
		t.Error("expected the underlying writer to have been hijacked")
	}
	// After a successful hijack, the interceptor must never render a
	// buffered/transformed final response on top of the hijacked connection.
	if len(writer.writes) != 0 {
		t.Errorf("expected no WriteHeader calls after hijack, got %d", len(writer.writes))
	}
	if len(writer.body) != 0 {
		t.Errorf("expected no buffered body writes after hijack, got %q", writer.body)
	}
}

func TestCloudEventInterceptor_HijackForwardsBufferedResponse(t *testing.T) {
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.Header().Set("X-Before-Hijack", "preserved")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("response-before-hijack"))

		hijacker := w.(http.Hijacker)
		conn, _, err := hijacker.Hijack()
		if err != nil {
			t.Fatalf("hijack: %v", err)
		}
		defer conn.Close()
	}))

	writer := newHijackableResponseWriter()
	handler.ServeHTTP(writer, cloudEventRequest(t, "com.test.event"))

	if !writer.hijacked {
		t.Error("expected the underlying writer to have been hijacked")
	}
	if got := writer.finalCode(); got != http.StatusOK {
		t.Errorf("status = %d, want %d", got, http.StatusOK)
	}
	if got := writer.finalHeader().Get("Content-Type"); got != "text/plain" {
		t.Errorf("Content-Type = %q, want text/plain", got)
	}
	if got := writer.finalHeader().Get("X-Before-Hijack"); got != "preserved" {
		t.Errorf("X-Before-Hijack = %q, want preserved", got)
	}
	if got := string(writer.body); got != "response-before-hijack" {
		t.Errorf("body = %q, want buffered response bytes forwarded before hijack", got)
	}
}

func TestCloudEventInterceptor_DoesNotExposeUnsupportedHijacker(t *testing.T) {
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := w.(http.Hijacker); ok {
			t.Error("recorder exposed http.Hijacker although the underlying writer does not support it")
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_after_failed_hijack","type":"test.process","queue":"default"}`))
	}))

	writer := newSequencedResponseWriter()
	handler.ServeHTTP(writer, cloudEventRequest(t, "com.test.event"))

	if got := writer.finalCode(); got != http.StatusCreated {
		t.Errorf("final status = %d, want %d", got, http.StatusCreated)
	}
}

func TestResponseRecorder_MirrorsUnderlyingCapabilities(t *testing.T) {
	tests := []struct {
		name         string
		writer       http.ResponseWriter
		wantFlusher  bool
		wantHijacker bool
	}{
		{
			name:   "neither",
			writer: newSequencedResponseWriter(),
		},
		{
			name:        "flusher only",
			writer:      newFlushableResponseWriter(),
			wantFlusher: true,
		},
		{
			name:         "hijacker only",
			writer:       newHijackableResponseWriter(),
			wantHijacker: true,
		},
		{
			name:         "flusher and hijacker",
			writer:       newFlushHijackableResponseWriter(),
			wantFlusher:  true,
			wantHijacker: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := newResponseRecorder(tt.writer)
			_, flushes := recorder.(http.Flusher)
			_, hijacks := recorder.(http.Hijacker)
			if flushes != tt.wantFlusher {
				t.Errorf("http.Flusher support = %t, want %t", flushes, tt.wantFlusher)
			}
			if hijacks != tt.wantHijacker {
				t.Errorf("http.Hijacker support = %t, want %t", hijacks, tt.wantHijacker)
			}
		})
	}
}

func TestCloudEventInterceptor_FlushEntersPermanentPassthrough(t *testing.T) {
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Fatal("expected recorder to mirror the underlying http.Flusher capability")
		}
		w.Header().Set("Content-Type", contentTypeJSON)
		w.Header().Set("ETag", `"stream-v1"`)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"stream":true}`))
		flusher.Flush()
		_, _ = w.Write([]byte("\nnext"))
	}))

	writer := newFlushableResponseWriter()
	handler.ServeHTTP(writer, cloudEventRequest(t, "com.test.event"))

	if writer.flushes != 1 {
		t.Errorf("flush calls = %d, want 1", writer.flushes)
	}
	if got := len(writer.writes); got != 1 {
		t.Fatalf("WriteHeader calls = %d, want 1", got)
	}
	if got := writer.finalCode(); got != http.StatusOK {
		t.Errorf("status = %d, want %d", got, http.StatusOK)
	}
	if got := string(writer.body); got != "{\"stream\":true}\nnext" {
		t.Errorf("body = %q, want flushed passthrough bytes", got)
	}
	if got := writer.finalHeader().Get("Content-Type"); got != contentTypeJSON {
		t.Errorf("Content-Type = %q, want passthrough %q", got, contentTypeJSON)
	}
	if got := writer.finalHeader().Get("ETag"); got != `"stream-v1"` {
		t.Errorf("ETag = %q, want passthrough validator", got)
	}
}

func TestResponseRecorder_SwitchingProtocolsForwardsAndCommitsFinalResponse(t *testing.T) {
	underlying := newSequencedResponseWriter()
	recorder := newResponseRecorder(underlying)
	recorder.Header().Set("X-Response-Stage", "switching")
	recorder.WriteHeader(http.StatusSwitchingProtocols)
	recorder.Header().Set("X-Response-Stage", "late")
	recorder.WriteHeader(http.StatusCreated)

	if !recorder.isPassthrough() {
		t.Fatal("expected the recorder to enter passthrough mode on 101")
	}
	if len(underlying.writes) != 1 {
		t.Fatalf("expected exactly one forwarded WriteHeader call, got %d", len(underlying.writes))
	}
	if got := underlying.finalCode(); got != http.StatusSwitchingProtocols {
		t.Errorf("forwarded status = %d, want %d", got, http.StatusSwitchingProtocols)
	}

	response := recorder.response()
	if response.statusCode != http.StatusSwitchingProtocols {
		t.Fatalf("status = %d, want %d", response.statusCode, http.StatusSwitchingProtocols)
	}
	if got := response.header.Get("X-Response-Stage"); got != "switching" {
		t.Errorf("X-Response-Stage = %q, want switching", got)
	}
}

func TestResponseRecorder_EarlyHintsForwardedBeforeFinalResponse(t *testing.T) {
	underlying := newSequencedResponseWriter()
	recorder := newResponseRecorder(underlying)
	recorder.Header().Set("X-Response-Stage", "early-hints")
	recorder.WriteHeader(http.StatusEarlyHints)
	recorder.Header().Set("X-Response-Stage", "final")
	recorder.WriteHeader(http.StatusCreated)
	recorder.Header().Set("X-Response-Stage", "late")
	_, _ = recorder.Write([]byte(`{"id":"job_early_hints"}`))

	if recorder.isPassthrough() {
		t.Fatal("a non-101 informational response must not enter passthrough mode")
	}
	if len(underlying.writes) != 1 {
		t.Fatalf("expected exactly one forwarded informational WriteHeader call, got %d", len(underlying.writes))
	}
	if got := underlying.finalCode(); got != http.StatusEarlyHints {
		t.Errorf("forwarded informational status = %d, want %d", got, http.StatusEarlyHints)
	}
	if got := underlying.finalHeader().Get("X-Response-Stage"); got != "early-hints" {
		t.Errorf("forwarded informational X-Response-Stage = %q, want early-hints", got)
	}

	response := recorder.response()
	if response.statusCode != http.StatusCreated {
		t.Fatalf("status = %d, want %d", response.statusCode, http.StatusCreated)
	}
	if got := response.header.Get("X-Response-Stage"); got != "final" {
		t.Errorf("X-Response-Stage = %q, want final", got)
	}
	if got := string(response.body); got != `{"id":"job_early_hints"}` {
		t.Errorf("body = %q, want final response body", got)
	}
}

// --- Response transformation status gating: only 201 Created (item 3) ---

func TestCloudEventInterceptor_201CreatedIsTransformedIntoLifecycleCloudEvent(t *testing.T) {
	const downstreamBody = `{"id":"job_created","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z","enqueued_at":"2026-08-03T06:30:02.123456789Z"}`
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(downstreamBody))
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequest(t, "com.test.event"))

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
	if got := rec.Header().Get("Content-Type"); got != contentTypeCE {
		t.Errorf("Content-Type = %q, want %q", got, contentTypeCE)
	}
	response := decodeValidCloudEvent(t, rec.Body.Bytes())
	if got := response.Subject(); got != "job_created" {
		t.Errorf("subject = %q, want job_created", got)
	}
	if got := response.Type(); got != bridge.DefaultTypePrefix+"job.enqueued" {
		t.Errorf("type = %q, want %q", got, bridge.DefaultTypePrefix+"job.enqueued")
	}
}

func TestCloudEventInterceptor_AvailableResponseWithoutEnqueuedAtFallsBack(t *testing.T) {
	const downstreamBody = `{"id":"job_without_enqueued_at","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"}`
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", contentTypeJSON)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(downstreamBody))
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequest(t, "com.test.event"))

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
	if got := rec.Header().Get("Content-Type"); got != contentTypeJSON {
		t.Errorf("Content-Type = %q, want fallback %q", got, contentTypeJSON)
	}
	if got := rec.Body.String(); got != downstreamBody {
		t.Errorf("body = %q, want unmodified response without authoritative enqueued_at", got)
	}
}

// TestCloudEventInterceptor_200UniqueJobIgnoreResponseIsUnchanged verifies
// the OJS unique-jobs "ignore" conflict strategy's 200 OK response (spec §
// ojs-unique-jobs.md 5.4: "Implementations MUST return an HTTP 200 OK status
// (not 201 Created) to distinguish from a newly created job") is never
// projected into a job.enqueued lifecycle CloudEvent, since no job was
// actually enqueued.
func TestCloudEventInterceptor_200UniqueJobIgnoreResponseIsUnchanged(t *testing.T) {
	const downstreamBody = `{"job":{"id":"job_existing","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"},"deduplicated":true}`
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", contentTypeJSON)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(downstreamBody))
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequest(t, "com.test.event"))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if got := rec.Header().Get("Content-Type"); got != contentTypeJSON {
		t.Errorf("Content-Type = %q, want unchanged %q", got, contentTypeJSON)
	}
	if got := rec.Body.String(); got != downstreamBody {
		t.Errorf("body = %q, want unchanged downstream body %q", got, downstreamBody)
	}
}

// --- Response transformation via bridge.EventToCloudEvent (item 4) ---

func TestCloudEventInterceptor_ResponseWithoutConfiguredSourceFallsBackToOriginalResponse(t *testing.T) {
	// No bridge.WithSource is configured, and the transformed response
	// carries no upstream source of its own (see responseJobLifecycleEvent),
	// so EventToCloudEvent inside transformCloudEventResponse now returns an
	// error instead of inventing DefaultSource. The existing
	// error-falls-back-to-the-original-response path handles this exactly
	// like any other transform failure, with no additional code required.
	const downstreamBody = `{"id":"job_123","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"}`
	handler := CloudEventInterceptor(
		WithBridgeOptions(bridge.WithTypeMap(map[string]string{"com.test.event": "test.process"})),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", contentTypeJSON)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(downstreamBody))
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequest(t, "com.test.event"))

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d: the enqueue itself must still succeed", rec.Code, http.StatusCreated)
	}
	if got := rec.Header().Get("Content-Type"); got != contentTypeJSON {
		t.Errorf("Content-Type = %q, want fallback %q (not %q)", got, contentTypeJSON, contentTypeCE)
	}
	if got := rec.Body.String(); got != downstreamBody {
		t.Errorf("body = %q, want the original downstream body unchanged", got)
	}
}

func TestCloudEventInterceptor_ResponseUsesCustomBridgeSourceAndTypePrefix(t *testing.T) {
	handler := CloudEventInterceptor(WithBridgeOptions(
		bridge.WithTypeMap(map[string]string{"com.test.event": "test.process"}),
		bridge.WithSource("ojs://custom-service/prod"),
		bridge.WithTypePrefix("com.acme.ojs."),
	))(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_custom","type":"test.process","queue":"custom","state":"available","created_at":"2026-08-03T06:30:02.123456789Z","enqueued_at":"2026-08-03T06:30:02.123456789Z"}`))
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequest(t, "com.test.event"))

	response := decodeValidCloudEvent(t, rec.Body.Bytes())
	if got := response.Source(); got != "ojs://custom-service/prod" {
		t.Errorf("source = %q, want %q", got, "ojs://custom-service/prod")
	}
	if got := response.Type(); got != "com.acme.ojs.job.enqueued" {
		t.Errorf("type = %q, want %q", got, "com.acme.ojs.job.enqueued")
	}
}

func TestCloudEventInterceptor_ResponseSourceDoesNotDeriveFromRequestProducer(t *testing.T) {
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_producer_independent","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z","enqueued_at":"2026-08-03T06:30:02.123456789Z"}`))
	}))

	req := cloudEventRequest(t, "com.test.event") // request CE source is "https://example.com"
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	response := decodeValidCloudEvent(t, rec.Body.Bytes())
	if got := response.Source(); got == "https://example.com" {
		t.Error("response source must not be derived from the inbound request's producer/source")
	}
	// interceptorForType configures bridge.WithSource("ojs://test-service/prod");
	// the response must use that configured source, not the request's.
	if got := response.Source(); got != "ojs://test-service/prod" {
		t.Errorf("source = %q, want the configured bridge source %q", got, "ojs://test-service/prod")
	}
}

func TestCloudEventInterceptor_ResponseSubjectIsJobIDWhenPresent(t *testing.T) {
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_777","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z","enqueued_at":"2026-08-03T06:30:02.123456789Z"}`))
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequest(t, "com.test.event"))

	response := decodeValidCloudEvent(t, rec.Body.Bytes())
	if got := response.Subject(); got != "job_777" {
		t.Errorf("subject = %q, want job_777", got)
	}
}

func TestCloudEventInterceptor_ResponseMissingOrEmptyJobIDFallsBack(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{
			name: "direct job missing id",
			body: `{"type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"}`,
		},
		{
			name: "nested job missing id",
			body: `{"request_id":"request-123","job":{"type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"}}`,
		},
		{
			name: "nested job empty id",
			body: `{"request_id":"request-123","job":{"id":"","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", contentTypeJSON)
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(tt.body))
			}))

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, cloudEventRequest(t, "com.test.event"))

			if got := rec.Header().Get("Content-Type"); got != contentTypeJSON {
				t.Errorf("Content-Type = %q, want unchanged %q", got, contentTypeJSON)
			}
			if got := rec.Body.String(); got != tt.body {
				t.Errorf("body = %q, want original response %q", got, tt.body)
			}
		})
	}
}

func TestCloudEventInterceptor_ResponseDataUsesJobEnqueuedSchema(t *testing.T) {
	const downstreamBody = `{"request_id":"request-123","job":{"id":"job_123","type":"billing.process","queue":"critical","priority":9007199254740993,"scheduled_at":"2026-08-03T06:30:02.123456789Z","state":"available","created_at":"2026-08-03T06:29:00Z","enqueued_at":"2026-08-03T06:30:02.123456789Z"},"large_correlation_id":9007199254740993}`
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", "request-123")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(downstreamBody))
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequest(t, "com.test.event"))

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusCreated)
	}
	if got := rec.Header().Get("X-Request-ID"); got != "request-123" {
		t.Errorf("X-Request-ID = %q, want request-123", got)
	}

	response := decodeValidCloudEvent(t, rec.Body.Bytes())
	if got := response.SpecVersion(); got != "1.0" {
		t.Errorf("specversion = %q, want 1.0", got)
	}
	if got := response.DataContentType(); got != "application/json" {
		t.Errorf("datacontenttype = %q, want application/json", got)
	}
	if got := response.Subject(); got != "job_123" {
		t.Errorf("subject = %q, want job_123", got)
	}
	wantTime := time.Date(2026, time.August, 3, 6, 30, 2, 123456789, time.UTC)
	if !response.Time().Equal(wantTime) {
		t.Errorf("time = %v, want authoritative enqueued_at %v", response.Time(), wantTime)
	}

	data := decodeEventDataMap(t, response)
	if got := data["job_type"]; got != "billing.process" {
		t.Errorf("job_type = %#v, want billing.process", got)
	}
	if got := data["queue"]; got != "critical" {
		t.Errorf("queue = %#v, want critical", got)
	}
	if got, ok := data["priority"].(json.Number); !ok || got.String() != "9007199254740993" {
		t.Errorf("priority = %#v, want exact large json.Number", data["priority"])
	}
	if got := data["scheduled_at"]; got != "2026-08-03T06:30:02.123456789Z" {
		t.Errorf("scheduled_at = %#v, want exact timestamp", got)
	}

	correlation, ok := data[enqueueResponseCorrelationField].(map[string]any)
	if !ok {
		t.Fatalf("%s = %T, want map[string]any", enqueueResponseCorrelationField, data[enqueueResponseCorrelationField])
	}
	largeID, ok := correlation["large_correlation_id"].(json.Number)
	if !ok || largeID.String() != "9007199254740993" {
		t.Errorf("large correlation id = %#v, want exact json.Number", correlation["large_correlation_id"])
	}
}

func TestCloudEventInterceptor_ResponseMissingRequiredJobFieldsFallsBack(t *testing.T) {
	const downstreamBody = `{"id":"job_incomplete","type":"test.process","state":"available"}`
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", contentTypeJSON)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(downstreamBody))
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequest(t, "com.test.event"))

	if got := rec.Header().Get("Content-Type"); got != contentTypeJSON {
		t.Errorf("Content-Type = %q, want unchanged %q", got, contentTypeJSON)
	}
	if got := rec.Body.String(); got != downstreamBody {
		t.Errorf("body = %q, want original response %q", got, downstreamBody)
	}
}

func TestCloudEventInterceptor_InvalidOptionalJobFieldsFallBack(t *testing.T) {
	const downstreamBody = `{"id":"job_optional","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02Z","priority":1.5,"scheduled_at":"not-a-timestamp"}`
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", contentTypeJSON)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(downstreamBody))
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequest(t, "com.test.event"))

	if got := rec.Header().Get("Content-Type"); got != contentTypeJSON {
		t.Errorf("Content-Type = %q, want fallback %q", got, contentTypeJSON)
	}
	if got := rec.Body.String(); got != downstreamBody {
		t.Errorf("body = %q, want original %q", got, downstreamBody)
	}
}

func TestCloudEventInterceptor_ResponseScheduledJobUsesScheduledSchema(t *testing.T) {
	const downstreamBody = `{"request_id":"schedule-123","job":{"id":"job_scheduled","type":"report.generate","queue":"reports","state":"scheduled","created_at":"2026-08-03T06:30:02.123456789Z","scheduled_at":"2026-08-04T09:00:00Z"},"large_correlation_id":9007199254740993}`
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(downstreamBody))
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequest(t, "com.test.event"))

	response := decodeValidCloudEvent(t, rec.Body.Bytes())
	if got := response.Type(); got != bridge.DefaultTypePrefix+jobScheduledEventName {
		t.Errorf("type = %q, want job.scheduled", got)
	}
	if got := response.Subject(); got != "job_scheduled" {
		t.Errorf("subject = %q, want job_scheduled", got)
	}
	wantTime := time.Date(2026, time.August, 3, 6, 30, 2, 123456789, time.UTC)
	if !response.Time().Equal(wantTime) {
		t.Errorf("time = %v, want created_at %v", response.Time(), wantTime)
	}
	data := decodeEventDataMap(t, response)
	if got := data["scheduled_at"]; got != "2026-08-04T09:00:00Z" {
		t.Errorf("scheduled_at = %#v, want future execution time", got)
	}
	correlation := data[enqueueResponseCorrelationField].(map[string]any)
	if got := correlation["large_correlation_id"].(json.Number).String(); got != "9007199254740993" {
		t.Errorf("large correlation id = %q, want exact value", got)
	}
}

func TestCloudEventInterceptor_ResponseChronologyBoundaries(t *testing.T) {
	tests := []struct {
		name          string
		body          string
		wantTransform bool
	}{
		{
			name:          "available occurrence may equal creation",
			body:          `{"id":"job_available_boundary","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z","enqueued_at":"2026-08-03T06:30:02.123456789Z"}`,
			wantTransform: true,
		},
		{
			name: "available occurrence before creation rejected",
			body: `{"id":"job_available_invalid","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z","enqueued_at":"2026-08-03T06:30:02.123456788Z"}`,
		},
		{
			name:          "available occurrence may equal scheduled time",
			body:          `{"id":"job_available_scheduled_boundary","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:29:02.123456789Z","enqueued_at":"2026-08-03T06:30:02.123456789Z","scheduled_at":"2026-08-03T06:30:02.123456789Z"}`,
			wantTransform: true,
		},
		{
			name: "available occurrence before scheduled time rejected",
			body: `{"id":"job_available_scheduled_invalid","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:29:02.123456789Z","enqueued_at":"2026-08-03T06:30:02.123456788Z","scheduled_at":"2026-08-03T06:30:02.123456789Z"}`,
		},
		{
			name: "available scheduled job without later occurrence rejected",
			body: `{"id":"job_available_scheduled_unproven","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:29:02.123456789Z","scheduled_at":"2026-08-03T06:30:02.123456789Z"}`,
		},
		{
			name: "scheduled time equal to creation rejected",
			body: `{"id":"job_scheduled_equal","type":"test.process","queue":"default","state":"scheduled","created_at":"2026-08-03T06:30:02.123456789Z","scheduled_at":"2026-08-03T06:30:02.123456789Z"}`,
		},
		{
			name:          "scheduled time after creation accepted",
			body:          `{"id":"job_scheduled_valid","type":"test.process","queue":"default","state":"scheduled","created_at":"2026-08-03T06:30:02.123456789Z","scheduled_at":"2026-08-03T06:30:02.123456790Z"}`,
			wantTransform: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", contentTypeJSON)
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(tt.body))
			}))
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, cloudEventRequest(t, "com.test.event"))

			if tt.wantTransform {
				if got := rec.Header().Get("Content-Type"); got != contentTypeCE {
					t.Errorf("Content-Type = %q, want transformed %q", got, contentTypeCE)
				}
				decodeValidCloudEvent(t, rec.Body.Bytes())
				return
			}
			if got := rec.Header().Get("Content-Type"); got != contentTypeJSON {
				t.Errorf("Content-Type = %q, want fallback %q", got, contentTypeJSON)
			}
			if got := rec.Body.String(); got != tt.body {
				t.Errorf("body = %q, want original %q", got, tt.body)
			}
		})
	}
}

func TestCloudEventInterceptor_UnsupportedMissingOrInconsistentJobFallsBack(t *testing.T) {
	tests := []struct {
		name string
		body string
	}{
		{
			name: "unsupported active state",
			body: `{"id":"job_active","type":"test.process","queue":"default","state":"active","created_at":"2026-08-03T06:30:02Z"}`,
		},
		{
			name: "available missing event time",
			body: `{"id":"job_available","type":"test.process","queue":"default","state":"available"}`,
		},
		{
			name: "available invalid preferred time",
			body: `{"id":"job_available","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02Z","enqueued_at":"invalid"}`,
		},
		{
			name: "available time before creation",
			body: `{"id":"job_available","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02Z","enqueued_at":"2026-08-03T06:29:02Z"}`,
		},
		{
			name: "scheduled missing scheduled at",
			body: `{"id":"job_scheduled","type":"test.process","queue":"default","state":"scheduled","created_at":"2026-08-03T06:30:02Z"}`,
		},
		{
			name: "scheduled before creation",
			body: `{"id":"job_scheduled","type":"test.process","queue":"default","state":"scheduled","created_at":"2026-08-03T06:30:02Z","scheduled_at":"2026-08-03T06:29:02Z"}`,
		},
		{
			name: "scheduled equal to creation",
			body: `{"id":"job_scheduled","type":"test.process","queue":"default","state":"scheduled","created_at":"2026-08-03T06:30:02Z","scheduled_at":"2026-08-03T06:30:02Z"}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", contentTypeJSON)
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(tt.body))
			}))
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, cloudEventRequest(t, "com.test.event"))

			if got := rec.Header().Get("Content-Type"); got != contentTypeJSON {
				t.Errorf("Content-Type = %q, want fallback %q", got, contentTypeJSON)
			}
			if got := rec.Body.String(); got != tt.body {
				t.Errorf("body = %q, want original %q", got, tt.body)
			}
		})
	}
}

func TestDecodeJSONMapUseNumber_PreservesLargeInteger(t *testing.T) {
	var decoded map[string]any
	if err := decodeJSONMapUseNumber([]byte(`{"value":9007199254740993}`), &decoded); err != nil {
		t.Fatalf("decode response map: %v", err)
	}

	value, ok := decoded["value"].(json.Number)
	if !ok {
		t.Fatalf("value type = %T, want json.Number", decoded["value"])
	}
	if got := value.String(); got != "9007199254740993" {
		t.Errorf("value = %q, want exact integer", got)
	}
}

func TestCloudEventInterceptor_ResponseProducerGeneratesUniqueOccurrenceUUIDs(t *testing.T) {
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_repeat","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z","enqueued_at":"2026-08-03T06:30:02.123456789Z"}`))
	}))

	// Distinct inbound CloudEvent ids: CE-012 deduplication now suppresses a
	// second request sharing the same (source, id) pair, and this test is
	// specifically about distinct response occurrences, not deduplication.
	first := httptest.NewRecorder()
	handler.ServeHTTP(first, cloudEventRequestWithID(t, "com.test.event", "ce_repeat_1"))
	second := httptest.NewRecorder()
	handler.ServeHTTP(second, cloudEventRequestWithID(t, "com.test.event", "ce_repeat_2"))

	firstResponse := decodeValidCloudEvent(t, first.Body.Bytes())
	secondResponse := decodeValidCloudEvent(t, second.Body.Bytes())

	if firstResponse.ID() == "" || secondResponse.ID() == "" {
		t.Fatal("expected non-empty response CloudEvent ids")
	}
	if firstResponse.ID() == secondResponse.ID() {
		t.Errorf("distinct response occurrences reused UUID %q", firstResponse.ID())
	}
	for _, id := range []string{firstResponse.ID(), secondResponse.ID()} {
		if len(id) != 36 || id[8] != '-' || id[13] != '-' || id[18] != '-' || id[23] != '-' ||
			id[14] != '4' || !strings.ContainsRune("89ab", rune(id[19])) {
			t.Errorf("response id = %q, want RFC 4122 version 4 UUID", id)
		}
	}
}

func TestCloudEventInterceptor_OverridesCallerIDWithOriginUUIDAcrossRequests(t *testing.T) {
	var calls int
	handler := CloudEventInterceptor(
		WithBridgeOptions(
			bridge.WithTypeMap(map[string]string{"com.test.event": "test.process"}),
			bridge.WithSource("ojs://test-service/prod"),
			bridge.WithEventID("single-occurrence-id"),
		),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(fmt.Sprintf(
			`{"id":"job_%d","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z","enqueued_at":"2026-08-03T06:30:02.123456789Z"}`,
			calls,
		)))
	}))

	// Distinct inbound CloudEvent ids: CE-012 deduplication now suppresses a
	// second request sharing the same (source, id) pair, and this test is
	// specifically about the middleware never reusing the caller's fixed
	// WithEventID for its own response occurrences, not deduplication.
	first := httptest.NewRecorder()
	handler.ServeHTTP(first, cloudEventRequestWithID(t, "com.test.event", "ce_override_1"))
	second := httptest.NewRecorder()
	handler.ServeHTTP(second, cloudEventRequestWithID(t, "com.test.event", "ce_override_2"))

	firstResponse := decodeValidCloudEvent(t, first.Body.Bytes())
	secondResponse := decodeValidCloudEvent(t, second.Body.Bytes())
	if firstResponse.ID() == "single-occurrence-id" || secondResponse.ID() == "single-occurrence-id" {
		t.Fatal("middleware reused the caller's fixed event ID")
	}
	if firstResponse.ID() == secondResponse.ID() {
		t.Errorf("different response occurrences produced the same UUID %q", firstResponse.ID())
	}
}

func TestCloudEventInterceptor_MalformedSuccessFallsBack(t *testing.T) {
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.Header().Set("X-Downstream", "preserved")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("not-json"))
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequest(t, "com.test.event"))

	if rec.Code != http.StatusAccepted {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusAccepted)
	}
	if got := rec.Header().Get("Content-Type"); got != "text/plain" {
		t.Errorf("Content-Type = %q, want text/plain", got)
	}
	if got := rec.Header().Get("X-Downstream"); got != "preserved" {
		t.Errorf("X-Downstream = %q, want preserved", got)
	}
	if got := rec.Body.String(); got != "not-json" {
		t.Errorf("body = %q, want not-json", got)
	}
}

// --- Bounded unauthenticated body reads (item 4) ---

func cloudEventBoundaryPayload(id string) []byte {
	payload, _ := json.Marshal(map[string]any{
		"specversion":     "1.0",
		"id":              id,
		"type":            "com.test.event",
		"source":          "https://example.com",
		"datacontenttype": "application/json",
		"data":            map[string]any{"padding": strings.Repeat("x", 32)},
	})
	return payload
}

func TestCloudEventInterceptor_BodyExactlyAtMaxBodyBytesIsAccepted(t *testing.T) {
	payload := cloudEventBoundaryPayload("ce_exact_boundary")
	handler := CloudEventInterceptor(
		WithBridgeOptions(bridge.WithTypeMap(map[string]string{"com.test.event": "test.process"})),
		WithMaxBodyBytes(int64(len(payload))),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))

	req := httptest.NewRequest("POST", "/jobs", bytes.NewReader(payload))
	req.Header.Set("Content-Type", contentTypeCE)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d (a body exactly at the configured limit must be accepted)", rec.Code, http.StatusCreated)
	}
}

func TestCloudEventInterceptor_BodyExceedingMaxBodyBytesReturns413(t *testing.T) {
	payload := cloudEventBoundaryPayload("ce_oversize")
	handler := CloudEventInterceptor(
		WithMaxBodyBytes(int64(len(payload) - 1)),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called for an oversized body")
	}))

	req := httptest.NewRequest("POST", "/jobs", bytes.NewReader(payload))
	req.Header.Set("Content-Type", contentTypeCE)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusRequestEntityTooLarge)
	}
	if got := rec.Header().Get("Content-Type"); got != contentTypeJSON {
		t.Errorf("Content-Type = %q, want %q", got, contentTypeJSON)
	}
	var decoded map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("decode error body: %v", err)
	}
	if decoded["error"] == "" {
		t.Error("expected a non-empty error message")
	}
}

func TestCloudEventInterceptor_ChunkedBodyExactlyAtMaxBodyBytesIsAccepted(t *testing.T) {
	payload := cloudEventBoundaryPayload("ce_chunked_boundary")
	handler := CloudEventInterceptor(
		WithBridgeOptions(bridge.WithTypeMap(map[string]string{"com.test.event": "test.process"})),
		WithMaxBodyBytes(int64(len(payload))),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))

	req := httptest.NewRequest("POST", "/jobs", newChunkedReader(payload, 3))
	req.Header.Set("Content-Type", contentTypeCE)
	// A chunked-transfer body has no Content-Length known ahead of time.
	req.ContentLength = -1
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want %d (a chunked body exactly at the limit must be accepted)", rec.Code, http.StatusCreated)
	}
}

func TestCloudEventInterceptor_ChunkedBodyExceedingMaxBodyBytesReturns413(t *testing.T) {
	payload := cloudEventBoundaryPayload("ce_chunked_oversize")
	handler := CloudEventInterceptor(
		WithMaxBodyBytes(int64(len(payload) - 1)),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called for an oversized chunked body")
	}))

	req := httptest.NewRequest("POST", "/jobs", newChunkedReader(payload, 3))
	req.Header.Set("Content-Type", contentTypeCE)
	req.ContentLength = -1
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusRequestEntityTooLarge)
	}
}

func TestCloudEventInterceptor_RequestReadFailure(t *testing.T) {
	handler := CloudEventInterceptor()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called after a request read failure")
	}))

	req := httptest.NewRequest("POST", "/jobs", nil)
	req.Header.Set("Content-Type", contentTypeCE)
	req.Body = &failingReadCloser{err: errors.New("read failed")}
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
	if got := rec.Header().Get("Content-Type"); got != contentTypeJSON {
		t.Errorf("Content-Type = %q, want %q", got, contentTypeJSON)
	}
	if got := rec.Body.String(); got != `{"error":"failed to read request body"}` {
		t.Errorf("body = %q, want request read error JSON", got)
	}
}

func TestWriteJSONError_EscapesMessageAndWritesExactlyOnce(t *testing.T) {
	const message = "quoted \"value\"\nwith control\tcharacters"
	writer := newFailingResponseWriter(nil)

	if err := writeJSONError(writer, http.StatusUnprocessableEntity, message); err != nil {
		t.Fatalf("write JSON error: %v", err)
	}
	if got := writer.header.Get("Content-Type"); got != contentTypeJSON {
		t.Errorf("Content-Type = %q, want %q", got, contentTypeJSON)
	}
	if got := writer.statusCodes; len(got) != 1 || got[0] != http.StatusUnprocessableEntity {
		t.Errorf("status writes = %v, want [%d]", got, http.StatusUnprocessableEntity)
	}
	if writer.writeCalls != 1 {
		t.Errorf("Write calls = %d, want 1", writer.writeCalls)
	}
	if !json.Valid(writer.body) {
		t.Fatalf("body is not valid JSON: %q", writer.body)
	}
	var decoded map[string]string
	if err := json.Unmarshal(writer.body, &decoded); err != nil {
		t.Fatalf("decode error body: %v", err)
	}
	if got := decoded["error"]; got != message {
		t.Errorf("error = %q, want %q", got, message)
	}
}

func TestCloudEventInterceptor_ErrorWriteFailureDoesNotRetry(t *testing.T) {
	handler := CloudEventInterceptor()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called for invalid CloudEvent JSON")
	}))
	writer := newFailingResponseWriter(errors.New("write failed"))
	req := httptest.NewRequest("POST", "/jobs", strings.NewReader("{invalid json"))
	req.Header.Set("Content-Type", contentTypeCE)

	handler.ServeHTTP(writer, req)

	if got := writer.statusCodes; len(got) != 1 || got[0] != http.StatusBadRequest {
		t.Errorf("status writes = %v, want [%d]", got, http.StatusBadRequest)
	}
	if writer.writeCalls != 1 {
		t.Errorf("Write calls = %d, want 1", writer.writeCalls)
	}
	if got := writer.header.Get("Content-Type"); got != contentTypeJSON {
		t.Errorf("Content-Type = %q, want %q", got, contentTypeJSON)
	}
}

func TestWriteJSONError_ShortWriteDoesNotRetry(t *testing.T) {
	writer := newShortResponseWriter()

	err := writeJSONError(writer, http.StatusBadRequest, "short write")
	if !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("error = %v, want io.ErrShortWrite", err)
	}
	if got := writer.statusCodes; len(got) != 1 || got[0] != http.StatusBadRequest {
		t.Errorf("status writes = %v, want [%d]", got, http.StatusBadRequest)
	}
	if writer.writeCalls != 1 {
		t.Errorf("Write calls = %d, want 1", writer.writeCalls)
	}
}

func TestRenderCloudEventResponse_MarshalFailureFallsBack(t *testing.T) {
	const originalBody = `{"id":"job_123","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z","enqueued_at":"2026-08-03T06:30:02.123456789Z"}`
	response := capturedResponse{
		header: http.Header{
			"Content-Length": []string{strconv.Itoa(len(originalBody))},
			"Content-Type":   []string{"application/json"},
			"X-Downstream":   []string{"preserved"},
		},
		statusCode: http.StatusCreated,
		body:       []byte(originalBody),
	}
	writer := newContentLengthResponseWriter()

	err := renderCloudEventResponse(
		writer,
		response,
		nil,
		func(any) ([]byte, error) { return nil, errors.New("marshal failed") },
	)
	if err != nil {
		t.Fatalf("render response: %v", err)
	}
	if got := writer.statusCodes; len(got) != 1 || got[0] != http.StatusCreated {
		t.Fatalf("status writes = %v, want [%d]", got, http.StatusCreated)
	}
	if got := string(writer.body); got != originalBody {
		t.Errorf("body = %q, want original downstream body", got)
	}
	if got := writer.header.Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	if got := writer.header.Get("Content-Length"); got != strconv.Itoa(len(originalBody)) {
		t.Errorf("Content-Length = %q, want original length %d", got, len(originalBody))
	}
}

func TestRenderCloudEventResponse_ReplacesTransformedContentLength(t *testing.T) {
	const originalBody = `{"id":"job_123","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z","enqueued_at":"2026-08-03T06:30:02.123456789Z"}`
	response := capturedResponse{
		header: http.Header{
			"Content-Length": []string{strconv.Itoa(len(originalBody))},
			"Content-Type":   []string{"application/json"},
		},
		statusCode: http.StatusCreated,
		body:       []byte(originalBody),
	}
	writer := newContentLengthResponseWriter()

	err := renderCloudEventResponse(writer, response, []bridge.Option{bridge.WithSource("ojs://test-service/prod")}, json.Marshal)
	if err != nil {
		t.Fatalf("render response: %v", err)
	}
	if got := writer.statusCodes; len(got) != 1 || got[0] != http.StatusCreated {
		t.Fatalf("status writes = %v, want [%d]", got, http.StatusCreated)
	}
	if got := writer.header.Get("Content-Length"); got != strconv.Itoa(len(writer.body)) {
		t.Errorf("Content-Length = %q, want transformed length %d", got, len(writer.body))
	}

	event := decodeValidCloudEvent(t, writer.body)
	if event.ID() == "" {
		t.Error("expected a non-empty transformed response id")
	}
	assertJobEnqueuedData(t, event, "test.process", "default")
}

func TestRenderCloudEventResponse_RemovesStaleRepresentationMetadata(t *testing.T) {
	const originalBody = `{"id":"job_metadata","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z","enqueued_at":"2026-08-03T06:30:02.123456789Z"}`
	response := capturedResponse{
		header: http.Header{
			"Accept-Ranges":  []string{"bytes"},
			"Content-Digest": []string{"sha-256=:old-content-digest:"},
			"Content-Length": []string{strconv.Itoa(len(originalBody))},
			"Content-Md5":    []string{"old-content-md5"},
			"Content-Range":  []string{"bytes 0-9/10"},
			"Content-Type":   []string{contentTypeJSON},
			"Digest":         []string{"sha-256=old-digest"},
			"Etag":           []string{`"old-etag"`},
			"Last-Modified":  []string{"Mon, 03 Aug 2026 06:30:02 GMT"},
			"Repr-Digest":    []string{"sha-256=:old-repr-digest:"},
			"Trailer":        []string{"Digest, Content-Digest, Repr-Digest, X-Trace-Trailer"},
			"X-Preserved":    []string{"yes"},
		},
		trailer: http.Header{
			"Content-Digest":  []string{"sha-256=:old-trailer-content-digest:"},
			"Digest":          []string{"sha-256=old-trailer-digest"},
			"Repr-Digest":     []string{"sha-256=:old-trailer-repr-digest:"},
			"X-Trace-Trailer": []string{"trace-value"},
		},
		statusCode: http.StatusCreated,
		body:       []byte(originalBody),
	}
	writer := httptest.NewRecorder()

	if err := renderCloudEventResponse(writer, response, []bridge.Option{bridge.WithSource("ojs://test-service/prod")}, json.Marshal); err != nil {
		t.Fatalf("render response: %v", err)
	}
	result := writer.Result()
	defer result.Body.Close()

	for _, name := range transformedRepresentationHeaders {
		if got := result.Header.Get(name); got != "" {
			t.Errorf("%s = %q, want removed after transformation", name, got)
		}
	}
	if got := result.Header.Get("X-Preserved"); got != "yes" {
		t.Errorf("X-Preserved = %q, want yes", got)
	}
	if got := result.Header.Get("Trailer"); got != "X-Trace-Trailer" {
		t.Errorf("Trailer = %q, want only X-Trace-Trailer", got)
	}
	for _, name := range []string{"Digest", "Content-Digest", "Repr-Digest"} {
		if got := result.Trailer.Get(name); got != "" {
			t.Errorf("%s trailer = %q, want removed", name, got)
		}
	}
	if got := result.Trailer.Get("X-Trace-Trailer"); got != "trace-value" {
		t.Errorf("X-Trace-Trailer = %q, want trace-value", got)
	}
}

func TestRenderCloudEventResponse_PassthroughRetainsRepresentationMetadata(t *testing.T) {
	const originalBody = `{"id":"job_accepted","type":"test.process","queue":"default"}`
	response := capturedResponse{
		header: http.Header{
			"Accept-Ranges":  []string{"bytes"},
			"Content-Digest": []string{"sha-256=:original-content-digest:"},
			"Content-Length": []string{strconv.Itoa(len(originalBody))},
			"Content-Md5":    []string{"original-content-md5"},
			"Content-Range":  []string{"bytes 0-9/10"},
			"Content-Type":   []string{contentTypeJSON},
			"Digest":         []string{"sha-256=original-digest"},
			"Etag":           []string{`"original-etag"`},
			"Last-Modified":  []string{"Mon, 03 Aug 2026 06:30:02 GMT"},
			"Repr-Digest":    []string{"sha-256=:original-repr-digest:"},
			"Trailer":        []string{"Content-Digest, Repr-Digest, X-Body-Digest"},
		},
		trailer: http.Header{
			"Content-Digest": []string{"sha-256=:original-trailer-content-digest:"},
			"Repr-Digest":    []string{"sha-256=:original-trailer-repr-digest:"},
			"X-Body-Digest":  []string{"sha-256=original-trailer"},
		},
		statusCode: http.StatusAccepted,
		body:       []byte(originalBody),
	}
	writer := httptest.NewRecorder()

	if err := renderCloudEventResponse(writer, response, nil, json.Marshal); err != nil {
		t.Fatalf("render response: %v", err)
	}
	result := writer.Result()
	defer result.Body.Close()

	if got := result.Header.Get("Content-Type"); got != contentTypeJSON {
		t.Errorf("Content-Type = %q, want passthrough %q", got, contentTypeJSON)
	}
	if got := result.Header.Get("Etag"); got != `"original-etag"` {
		t.Errorf("ETag = %q, want original validator", got)
	}
	if got := result.Header.Get("Content-Md5"); got != "original-content-md5" {
		t.Errorf("Content-MD5 = %q, want original value", got)
	}
	if got := result.Header.Get("Digest"); got != "sha-256=original-digest" {
		t.Errorf("Digest = %q, want original value", got)
	}
	if got := result.Header.Get("Content-Digest"); got != "sha-256=:original-content-digest:" {
		t.Errorf("Content-Digest = %q, want original value", got)
	}
	if got := result.Header.Get("Repr-Digest"); got != "sha-256=:original-repr-digest:" {
		t.Errorf("Repr-Digest = %q, want original value", got)
	}
	if got := result.Header.Get("Content-Range"); got != "bytes 0-9/10" {
		t.Errorf("Content-Range = %q, want original value", got)
	}
	if got := result.Header.Get("Accept-Ranges"); got != "bytes" {
		t.Errorf("Accept-Ranges = %q, want original value", got)
	}
	if got := result.Header.Get("Last-Modified"); got != "Mon, 03 Aug 2026 06:30:02 GMT" {
		t.Errorf("Last-Modified = %q, want original value", got)
	}
	if got := result.Trailer.Get("X-Body-Digest"); got != "sha-256=original-trailer" {
		t.Errorf("X-Body-Digest = %q, want original trailer", got)
	}
	if got := result.Trailer.Get("Content-Digest"); got != "sha-256=:original-trailer-content-digest:" {
		t.Errorf("Content-Digest trailer = %q, want original value", got)
	}
	if got := result.Trailer.Get("Repr-Digest"); got != "sha-256=:original-trailer-repr-digest:" {
		t.Errorf("Repr-Digest trailer = %q, want original value", got)
	}
	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatalf("read passthrough body: %v", err)
	}
	if got := string(body); got != originalBody {
		t.Errorf("body = %q, want unchanged %q", got, originalBody)
	}
}

func TestCloudEventInterceptor_PreservesTransformedResponseTrailers(t *testing.T) {
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Trailer", "X-After-Header, X-After-Write")
		w.Header().Set("X-Ordinary", "committed")
		w.WriteHeader(http.StatusCreated)
		w.Header().Set("X-After-Header", "declared-after-header")
		_, _ = w.Write([]byte(`{"id":"job_trailers","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z","enqueued_at":"2026-08-03T06:30:02.123456789Z"}`))
		w.Header().Set("X-After-Write", "declared-after-write")
		w.Header().Set(http.TrailerPrefix+"X-Prefixed", "prefixed-after-write")
		w.Header().Set("X-Ordinary-Late", "ignored")
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequest(t, "com.test.event"))
	result := rec.Result()
	defer result.Body.Close()

	if result.StatusCode != http.StatusCreated {
		t.Fatalf("status = %d, want %d", result.StatusCode, http.StatusCreated)
	}
	if got := result.Header.Get("Content-Type"); got != contentTypeCE {
		t.Errorf("Content-Type = %q, want %q", got, contentTypeCE)
	}
	if got := result.Header.Get("X-Ordinary"); got != "committed" {
		t.Errorf("X-Ordinary = %q, want committed", got)
	}
	if got := result.Header.Get("X-Ordinary-Late"); got != "" {
		t.Errorf("X-Ordinary-Late = %q, want empty", got)
	}
	if got := result.Header.Get("Trailer"); got != "X-After-Header, X-After-Write" {
		t.Errorf("Trailer = %q, want declared trailer names", got)
	}
	assertTrailer(t, result.Trailer, "X-After-Header", "declared-after-header")
	assertTrailer(t, result.Trailer, "X-After-Write", "declared-after-write")
	assertTrailer(t, result.Trailer, "X-Prefixed", "prefixed-after-write")

	var response cloudevents.Event
	if err := json.NewDecoder(result.Body).Decode(&response); err != nil {
		t.Fatalf("decode response CloudEvent: %v", err)
	}
	if err := response.Validate(); err != nil {
		t.Fatalf("validate response CloudEvent: %v", err)
	}
	if response.ID() == "" {
		t.Error("expected a non-empty response id")
	}
	assertJobEnqueuedData(t, response, "test.process", "default")
}

func TestCloudEventInterceptor_PreservesFallbackResponseTrailers(t *testing.T) {
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.Header().Set("Trailer", "X-Fallback-Declared")
		w.WriteHeader(http.StatusAccepted)
		w.Header().Set("X-Fallback-Declared", "declared-after-header")
		_, _ = w.Write([]byte("not-json"))
		w.Header().Set(http.TrailerPrefix+"X-Fallback-Prefixed", "prefixed-after-write")
		w.Header().Set("X-Fallback-Late", "ignored")
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequest(t, "com.test.event"))
	result := rec.Result()
	defer result.Body.Close()

	if result.StatusCode != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", result.StatusCode, http.StatusAccepted)
	}
	if got := result.Header.Get("Content-Type"); got != "text/plain" {
		t.Errorf("Content-Type = %q, want text/plain", got)
	}
	if got := result.Header.Get("X-Fallback-Late"); got != "" {
		t.Errorf("X-Fallback-Late = %q, want empty", got)
	}
	if got := result.Header.Get("Trailer"); got != "X-Fallback-Declared" {
		t.Errorf("Trailer = %q, want X-Fallback-Declared", got)
	}
	assertTrailer(t, result.Trailer, "X-Fallback-Declared", "declared-after-header")
	assertTrailer(t, result.Trailer, "X-Fallback-Prefixed", "prefixed-after-write")

	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatalf("read fallback body: %v", err)
	}
	if got := string(body); got != "not-json" {
		t.Errorf("body = %q, want not-json", got)
	}
}

func TestCloudEventInterceptor_WriteFailureDoesNotRetry(t *testing.T) {
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_123","type":"test.process","queue":"default"}`))
	}))
	writer := newFailingResponseWriter(errors.New("write failed"))

	handler.ServeHTTP(writer, cloudEventRequest(t, "com.test.event"))

	if got := len(writer.statusCodes); got != 1 {
		t.Errorf("WriteHeader calls = %d, want 1", got)
	}
	if got := writer.writeCalls; got != 1 {
		t.Errorf("Write calls = %d, want 1", got)
	}
}

func assertTrailer(t *testing.T, trailer http.Header, name, want string) {
	t.Helper()
	if got := trailer.Get(name); got != want {
		t.Errorf("trailer %s = %q, want %q", name, got, want)
	}
}

// interceptorForType builds a CloudEventInterceptor configured with a single
// type mapping and a source, so response transformation (which requires a
// configured bridge source; see EventToCloudEvent) succeeds by default for
// tests exercising that pipeline. Tests that specifically need to exercise
// the no-configured-source fallback build their own handler directly instead
// of using this helper.
func interceptorForType(eventType string, next http.Handler) http.Handler {
	return CloudEventInterceptor(
		WithBridgeOptions(
			bridge.WithTypeMap(map[string]string{eventType: "test.process"}),
			bridge.WithSource("ojs://test-service/prod"),
		),
	)(next)
}

func cloudEventRequest(t *testing.T, eventType string) *http.Request {
	t.Helper()
	return cloudEventRequestWithID(t, eventType, "ce_test")
}

func cloudEventRequestWithID(t *testing.T, eventType, eventID string) *http.Request {
	t.Helper()
	return cloudEventRequestWithSourceAndID(t, eventType, "https://example.com", eventID)
}

// cloudEventRequestWithSourceAndID builds a single structured CloudEvent
// request with an explicit source, for tests asserting CE-012 deduplication
// keys on the composite (source, id) pair rather than id alone.
func cloudEventRequestWithSourceAndID(t *testing.T, eventType, source, eventID string) *http.Request {
	t.Helper()

	body, err := json.Marshal(map[string]any{
		"specversion":     "1.0",
		"id":              eventID,
		"type":            eventType,
		"source":          source,
		"datacontenttype": "application/json",
		"data":            map[string]any{"key": "value"},
	})
	if err != nil {
		t.Fatalf("marshal request CloudEvent: %v", err)
	}

	req := httptest.NewRequest("POST", "/jobs", bytes.NewReader(body))
	req.Header.Set("Content-Type", contentTypeCE)
	return req
}

func decodeValidCloudEvent(t *testing.T, body []byte) cloudevents.Event {
	t.Helper()

	var event cloudevents.Event
	if err := json.Unmarshal(body, &event); err != nil {
		t.Fatalf("unmarshal response CloudEvent: %v", err)
	}
	if err := event.Validate(); err != nil {
		t.Fatalf("validate response CloudEvent: %v", err)
	}
	return event
}

func decodeEventDataMap(t *testing.T, event cloudevents.Event) map[string]any {
	t.Helper()

	var data map[string]any
	decoder := json.NewDecoder(bytes.NewReader(event.Data()))
	decoder.UseNumber()
	if err := decoder.Decode(&data); err != nil {
		t.Fatalf("decode CloudEvent data: %v", err)
	}
	return data
}

func assertJobEnqueuedData(t *testing.T, event cloudevents.Event, jobType, queue string) {
	t.Helper()

	data := decodeEventDataMap(t, event)
	if got := data["job_type"]; got != jobType {
		t.Errorf("job_type = %#v, want %q", got, jobType)
	}
	if got := data["queue"]; got != queue {
		t.Errorf("queue = %#v, want %q", got, queue)
	}
	if _, ok := data[enqueueResponseCorrelationField].(map[string]any); !ok {
		t.Errorf("%s = %T, want map[string]any", enqueueResponseCorrelationField, data[enqueueResponseCorrelationField])
	}
}

type failingReadCloser struct {
	err error
}

func (r *failingReadCloser) Read([]byte) (int, error) {
	return 0, r.err
}

func (r *failingReadCloser) Close() error {
	return nil
}

// chunkedReader delivers data a few bytes per Read call and reports no
// Content-Length ahead of time, simulating an HTTP/1.1 chunked-transfer-
// encoded request body so bounded-body-read tests exercise enforcement
// across many small reads rather than a single buffer sized from a known
// Content-Length.
type chunkedReader struct {
	remaining []byte
	chunkSize int
}

func newChunkedReader(data []byte, chunkSize int) io.Reader {
	return &chunkedReader{remaining: data, chunkSize: chunkSize}
}

func (r *chunkedReader) Read(p []byte) (int, error) {
	if len(r.remaining) == 0 {
		return 0, io.EOF
	}
	n := r.chunkSize
	if n > len(p) {
		n = len(p)
	}
	if n > len(r.remaining) {
		n = len(r.remaining)
	}
	copy(p, r.remaining[:n])
	r.remaining = r.remaining[n:]
	return n, nil
}

type failingResponseWriter struct {
	header      http.Header
	statusCodes []int
	body        []byte
	writeCalls  int
	writeErr    error
}

type shortResponseWriter struct {
	header      http.Header
	statusCodes []int
	writeCalls  int
}

type contentLengthResponseWriter struct {
	header      http.Header
	statusCodes []int
	body        []byte
}

func newContentLengthResponseWriter() *contentLengthResponseWriter {
	return &contentLengthResponseWriter{header: make(http.Header)}
}

func (w *contentLengthResponseWriter) Header() http.Header {
	return w.header
}

func (w *contentLengthResponseWriter) WriteHeader(code int) {
	w.statusCodes = append(w.statusCodes, code)
}

func (w *contentLengthResponseWriter) Write(body []byte) (int, error) {
	if value := w.header.Get("Content-Length"); value != "" {
		length, err := strconv.Atoi(value)
		if err != nil || len(w.body)+len(body) > length {
			return 0, http.ErrContentLength
		}
	}
	w.body = append(w.body, body...)
	return len(body), nil
}

func newFailingResponseWriter(writeErr error) *failingResponseWriter {
	return &failingResponseWriter{
		header:   make(http.Header),
		writeErr: writeErr,
	}
}

func (w *failingResponseWriter) Header() http.Header {
	return w.header
}

func (w *failingResponseWriter) WriteHeader(code int) {
	w.statusCodes = append(w.statusCodes, code)
}

func (w *failingResponseWriter) Write(body []byte) (int, error) {
	w.writeCalls++
	if w.writeErr != nil {
		return 0, w.writeErr
	}
	w.body = append(w.body, body...)
	return len(body), nil
}

func newShortResponseWriter() *shortResponseWriter {
	return &shortResponseWriter{header: make(http.Header)}
}

func (w *shortResponseWriter) Header() http.Header {
	return w.header
}

func (w *shortResponseWriter) WriteHeader(code int) {
	w.statusCodes = append(w.statusCodes, code)
}

func (w *shortResponseWriter) Write(body []byte) (int, error) {
	w.writeCalls++
	return len(body) - 1, nil
}

// headerWrite records a single WriteHeader call together with a snapshot of
// the response headers as they were set at the time of that call.
type headerWrite struct {
	code   int
	header http.Header
}

// sequencedResponseWriter is a minimal http.ResponseWriter test double that,
// unlike httptest.ResponseRecorder, supports multiple WriteHeader calls. Real
// net/http servers allow any number of non-101 1xx informational responses to
// precede the single final response (RFC 8297); httptest.ResponseRecorder
// collapses every WriteHeader call after the first into a no-op, which makes
// it unsuitable for exercising that behavior.
type sequencedResponseWriter struct {
	header http.Header
	writes []headerWrite
	body   []byte
}

func newSequencedResponseWriter() *sequencedResponseWriter {
	return &sequencedResponseWriter{header: make(http.Header)}
}

func (w *sequencedResponseWriter) Header() http.Header {
	return w.header
}

func (w *sequencedResponseWriter) WriteHeader(code int) {
	w.writes = append(w.writes, headerWrite{code: code, header: w.header.Clone()})
}

func (w *sequencedResponseWriter) Write(b []byte) (int, error) {
	if len(w.writes) == 0 {
		w.WriteHeader(http.StatusOK)
	}
	w.body = append(w.body, b...)
	return len(b), nil
}

// finalCode returns the status code of the last WriteHeader call, i.e. the
// final response after any informational responses have been forwarded.
func (w *sequencedResponseWriter) finalCode() int {
	if len(w.writes) == 0 {
		return 0
	}
	return w.writes[len(w.writes)-1].code
}

// finalHeader returns the header snapshot taken at the last WriteHeader call.
func (w *sequencedResponseWriter) finalHeader() http.Header {
	if len(w.writes) == 0 {
		return make(http.Header)
	}
	return w.writes[len(w.writes)-1].header
}

// informationalCodes returns every WriteHeader code except the final one.
func (w *sequencedResponseWriter) informationalCodes() []int {
	if len(w.writes) <= 1 {
		return nil
	}
	codes := make([]int, 0, len(w.writes)-1)
	for _, write := range w.writes[:len(w.writes)-1] {
		codes = append(codes, write.code)
	}
	return codes
}

// hijackableResponseWriter extends sequencedResponseWriter with a working
// http.Hijacker implementation, for exercising connection hijacking (e.g.
// WebSocket upgrades) without buffering or transforming the hijacked bytes.
type hijackableResponseWriter struct {
	*sequencedResponseWriter
	hijacked bool
}

func newHijackableResponseWriter() *hijackableResponseWriter {
	return &hijackableResponseWriter{sequencedResponseWriter: newSequencedResponseWriter()}
}

func (w *hijackableResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	w.hijacked = true
	server, client := net.Pipe()
	go func() {
		buf := make([]byte, 1024)
		for {
			if _, err := client.Read(buf); err != nil {
				return
			}
		}
	}()
	return server, bufio.NewReadWriter(bufio.NewReader(server), bufio.NewWriter(server)), nil
}

type flushableResponseWriter struct {
	*sequencedResponseWriter
	flushes int
}

func newFlushableResponseWriter() *flushableResponseWriter {
	return &flushableResponseWriter{sequencedResponseWriter: newSequencedResponseWriter()}
}

func (w *flushableResponseWriter) Flush() {
	w.flushes++
}

type flushHijackableResponseWriter struct {
	*hijackableResponseWriter
	flushes int
}

func newFlushHijackableResponseWriter() *flushHijackableResponseWriter {
	return &flushHijackableResponseWriter{hijackableResponseWriter: newHijackableResponseWriter()}
}

func (w *flushHijackableResponseWriter) Flush() {
	w.flushes++
}

type flushErrorResponseWriter struct {
	*sequencedResponseWriter
	flushError error
	flushCalls int
}

func newFlushErrorResponseWriter(flushError error) *flushErrorResponseWriter {
	return &flushErrorResponseWriter{
		sequencedResponseWriter: newSequencedResponseWriter(),
		flushError:              flushError,
	}
}

func (w *flushErrorResponseWriter) FlushError() error {
	w.flushCalls++
	return w.flushError
}

type controllerResponseWriter struct {
	*sequencedResponseWriter
	readDeadline  time.Time
	writeDeadline time.Time
	fullDuplex    bool
}

func newControllerResponseWriter() *controllerResponseWriter {
	return &controllerResponseWriter{sequencedResponseWriter: newSequencedResponseWriter()}
}

func (w *controllerResponseWriter) SetReadDeadline(deadline time.Time) error {
	w.readDeadline = deadline
	return nil
}

func (w *controllerResponseWriter) SetWriteDeadline(deadline time.Time) error {
	w.writeDeadline = deadline
	return nil
}

func (w *controllerResponseWriter) EnableFullDuplex() error {
	w.fullDuplex = true
	return nil
}

func TestResponseRecorderPreservesCapabilitySpecificInterfaces(t *testing.T) {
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
			recorder := newResponseRecorder(tt.writer)
			if _, ok := recorder.(http.Flusher); ok != tt.flusher {
				t.Errorf("http.Flusher exposed = %v, want %v", ok, tt.flusher)
			}
			if _, ok := recorder.(http.Hijacker); ok != tt.hijacker {
				t.Errorf("http.Hijacker exposed = %v, want %v", ok, tt.hijacker)
			}
			if _, ok := recorder.(flushErrorer); ok != tt.flushError {
				t.Errorf("FlushError exposed = %v, want %v", ok, tt.flushError)
			}
			unwrapper, ok := recorder.(interface{ Unwrap() http.ResponseWriter })
			if !ok {
				t.Fatal("recorder does not expose Unwrap for http.ResponseController")
			}
			if got := unwrapper.Unwrap(); got != tt.writer {
				t.Errorf("Unwrap() = %T, want the underlying %T", got, tt.writer)
			}
		})
	}
}

func TestCloudEventInterceptor_ResponseControllerForwardsUnderlyingCapabilities(t *testing.T) {
	readDeadline := time.Date(2026, time.August, 3, 12, 0, 0, 0, time.UTC)
	writeDeadline := readDeadline.Add(time.Minute)
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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

	handler.ServeHTTP(writer, cloudEventRequestWithID(t, "com.test.event", "ce_response_controller"))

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

func TestCloudEventInterceptor_ResponseControllerForwardsFlushError(t *testing.T) {
	flushErr := errors.New("flush failed")
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("downstream response"))
		if err := http.NewResponseController(w).Flush(); !errors.Is(err, flushErr) {
			t.Errorf("ResponseController.Flush() error = %v, want %v", err, flushErr)
		}
	}))
	writer := newFlushErrorResponseWriter(flushErr)

	handler.ServeHTTP(writer, cloudEventRequestWithID(t, "com.test.event", "ce_flush_error"))

	if writer.flushCalls != 1 {
		t.Errorf("FlushError calls = %d, want 1", writer.flushCalls)
	}
	if got := writer.finalCode(); got != http.StatusAccepted {
		t.Errorf("status = %d, want %d", got, http.StatusAccepted)
	}
	if got := string(writer.body); got != "downstream response" {
		t.Errorf("body = %q, want forwarded downstream response", got)
	}
}

type flushErrorHijackableResponseWriter struct {
	*flushHijackableResponseWriter
	flushError error
	flushCalls int
}

func newFlushErrorHijackableResponseWriter(flushError error) *flushErrorHijackableResponseWriter {
	return &flushErrorHijackableResponseWriter{
		flushHijackableResponseWriter: newFlushHijackableResponseWriter(),
		flushError:                    flushError,
	}
}

func (w *flushErrorHijackableResponseWriter) FlushError() error {
	w.flushCalls++
	return w.flushError
}

// --- CE-012 deduplication (single CloudEvent path) ---

// alwaysDuplicateDeduplicator is a minimal injectable Deduplicator test
// double whose Reserve always reports a duplicate, regardless of key, so it
// exercises WithDeduplicator without depending on the built-in
// MemoryDeduplicator.
type alwaysDuplicateDeduplicator struct{}

func (alwaysDuplicateDeduplicator) Reserve(DeduplicationKey) ReserveOutcome {
	return ReserveDuplicate
}
func (alwaysDuplicateDeduplicator) Commit(DeduplicationKey)  {}
func (alwaysDuplicateDeduplicator) Release(DeduplicationKey) {}

type alwaysInFlightDeduplicator struct{}

func (alwaysInFlightDeduplicator) Reserve(DeduplicationKey) ReserveOutcome {
	return ReserveInFlight
}
func (alwaysInFlightDeduplicator) Commit(DeduplicationKey)  {}
func (alwaysInFlightDeduplicator) Release(DeduplicationKey) {}

// alwaysAtCapacityDeduplicator is an injectable Deduplicator test double
// whose Reserve always reports ReserveAtCapacity, exercising the bounded
// JSON 503 backpressure path (CEB-046) without having to fill a real store.
type alwaysAtCapacityDeduplicator struct{}

func (alwaysAtCapacityDeduplicator) Reserve(DeduplicationKey) ReserveOutcome {
	return ReserveAtCapacity
}
func (alwaysAtCapacityDeduplicator) Commit(DeduplicationKey)  {}
func (alwaysAtCapacityDeduplicator) Release(DeduplicationKey) {}

type recordingDeduplicator struct {
	reserved  []DeduplicationKey
	committed []DeduplicationKey
	released  []DeduplicationKey
}

func (d *recordingDeduplicator) Reserve(key DeduplicationKey) ReserveOutcome {
	d.reserved = append(d.reserved, key)
	return ReserveAcquired
}

func (d *recordingDeduplicator) Commit(key DeduplicationKey) {
	d.committed = append(d.committed, key)
}

func (d *recordingDeduplicator) Release(key DeduplicationKey) {
	d.released = append(d.released, key)
}

func TestCloudEventInterceptor_DuplicateCloudEventReturns204WithoutSecondEnqueue(t *testing.T) {
	var downstreamCalls int
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_dup","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"}`))
	}))

	first := httptest.NewRecorder()
	handler.ServeHTTP(first, cloudEventRequestWithID(t, "com.test.event", "ce_duplicate_1"))
	if first.Code != http.StatusCreated {
		t.Fatalf("first status = %d, want %d", first.Code, http.StatusCreated)
	}

	second := httptest.NewRecorder()
	handler.ServeHTTP(second, cloudEventRequestWithID(t, "com.test.event", "ce_duplicate_1"))

	if downstreamCalls != 1 {
		t.Errorf("downstream calls = %d, want 1: a committed duplicate must not be forwarded again", downstreamCalls)
	}
	if second.Code != http.StatusNoContent {
		t.Errorf("duplicate status = %d, want %d", second.Code, http.StatusNoContent)
	}
	if got := second.Header().Get(HeaderDuplicateEvent); got != "true" {
		t.Errorf("%s = %q, want %q", HeaderDuplicateEvent, got, "true")
	}
	if second.Body.Len() != 0 {
		t.Errorf("duplicate body = %q, want empty", second.Body.String())
	}
}

func TestCloudEventInterceptor_ConcurrentDuplicatesOnlyEnqueueOnce(t *testing.T) {
	const requests = 32

	var downstreamCalls atomic.Int64
	downstreamEntered := make(chan struct{})
	releaseDownstream := make(chan struct{})
	var enteredOnce sync.Once
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() { close(releaseDownstream) })
	}
	defer release()

	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls.Add(1)
		enteredOnce.Do(func() { close(downstreamEntered) })
		<-releaseDownstream
		w.WriteHeader(http.StatusCreated)
	}))

	type result struct {
		status          int
		duplicateHeader string
		retryAfter      string
	}
	results := make(chan result, requests)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, cloudEventRequestWithID(t, "com.test.event", "ce_concurrent_duplicate"))
			results <- result{
				status:          rec.Code,
				duplicateHeader: rec.Header().Get(HeaderDuplicateEvent),
				retryAfter:      rec.Header().Get("Retry-After"),
			}
		}()
	}
	close(start)

	select {
	case <-downstreamEntered:
	case <-time.After(5 * time.Second):
		release()
		wg.Wait()
		t.Fatal("timed out waiting for the single reserved request to reach downstream")
	}

	for i := 0; i < requests-1; i++ {
		select {
		case got := <-results:
			if got.status != http.StatusServiceUnavailable ||
				got.duplicateHeader != "" ||
				got.retryAfter != strconv.Itoa(deduplicationRetryAfterSeconds) {
				release()
				wg.Wait()
				t.Fatalf("in-flight result = %+v, want 503 with Retry-After and no duplicate header", got)
			}
		case <-time.After(5 * time.Second):
			release()
			wg.Wait()
			t.Fatal("concurrent requests did not resolve as retryable in-flight failures")
		}

	}

	release()
	last := <-results
	wg.Wait()

	if last.status != http.StatusCreated {
		t.Errorf("reserved request status = %d, want %d", last.status, http.StatusCreated)
	}
	if got := downstreamCalls.Load(); got != 1 {
		t.Errorf("downstream calls = %d, want exactly 1", got)
	}
}

func TestCloudEventInterceptor_InFlightRequestRetriesAfterOwnerFailure(t *testing.T) {
	var downstreamCalls atomic.Int64
	ownerEntered := make(chan struct{})
	releaseOwner := make(chan struct{})
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := downstreamCalls.Add(1)
		if call == 1 {
			close(ownerEntered)
			<-releaseOwner
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusCreated)
	}))

	ownerResult := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, cloudEventRequestWithID(t, "com.test.event", "ce_owner_failure_retry"))
		ownerResult <- rec
	}()

	select {
	case <-ownerEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the owner request")
	}

	inFlight := httptest.NewRecorder()
	handler.ServeHTTP(inFlight, cloudEventRequestWithID(t, "com.test.event", "ce_owner_failure_retry"))
	if inFlight.Code != http.StatusServiceUnavailable {
		t.Fatalf("in-flight status = %d, want %d", inFlight.Code, http.StatusServiceUnavailable)
	}
	if got := inFlight.Header().Get("Retry-After"); got != strconv.Itoa(deduplicationRetryAfterSeconds) {
		t.Errorf("Retry-After = %q, want %d", got, deduplicationRetryAfterSeconds)
	}
	if got := inFlight.Header().Get(HeaderDuplicateEvent); got != "" {
		t.Errorf("%s = %q, want unset for an in-flight request", HeaderDuplicateEvent, got)
	}
	var failureBody map[string]string
	if err := json.Unmarshal(inFlight.Body.Bytes(), &failureBody); err != nil {
		t.Fatalf("in-flight body is not valid JSON: %v", err)
	}
	if failureBody["error"] != deduplicatorInFlightMessage {
		t.Errorf("error = %q, want %q", failureBody["error"], deduplicatorInFlightMessage)
	}

	close(releaseOwner)
	owner := <-ownerResult
	if owner.Code != http.StatusInternalServerError {
		t.Fatalf("owner status = %d, want %d", owner.Code, http.StatusInternalServerError)
	}

	retry := httptest.NewRecorder()
	handler.ServeHTTP(retry, cloudEventRequestWithID(t, "com.test.event", "ce_owner_failure_retry"))
	if retry.Code != http.StatusCreated {
		t.Errorf("retry status = %d, want %d after owner failure released the reservation", retry.Code, http.StatusCreated)
	}
	if got := downstreamCalls.Load(); got != 2 {
		t.Errorf("downstream calls = %d, want 2", got)
	}
}

func TestCloudEventInterceptor_InjectedInFlightDeduplicatorReturnsRetryable503(t *testing.T) {
	handler := CloudEventInterceptor(
		WithBridgeOptions(bridge.WithTypeMap(map[string]string{"com.test.event": "test.process"})),
		WithDeduplicator(alwaysInFlightDeduplicator{}),
	)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("downstream enqueue handler must not be called for an in-flight reservation")
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequestWithID(t, "com.test.event", "ce_injected_in_flight"))

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusServiceUnavailable)
	}
	if got := rec.Header().Get("Retry-After"); got != strconv.Itoa(deduplicationRetryAfterSeconds) {
		t.Errorf("Retry-After = %q, want %d", got, deduplicationRetryAfterSeconds)
	}
	if got := rec.Header().Get(HeaderDuplicateEvent); got != "" {
		t.Errorf("%s = %q, want unset", HeaderDuplicateEvent, got)
	}
}

func TestCloudEventInterceptor_FilteredEventDoesNotSetDuplicateHeader(t *testing.T) {
	handler := CloudEventInterceptor(
		WithBridgeOptions(bridge.WithAllowedTypes("org.openjobspec.trigger.sms.send")),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("downstream enqueue handler must not be called for a filtered CloudEvent")
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequest(t, "org.openjobspec.trigger.email.send"))

	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusNoContent)
	}
	if got := rec.Header().Get(HeaderDuplicateEvent); got != "" {
		t.Errorf("%s = %q, want unset for a type-filtered (not duplicate) event", HeaderDuplicateEvent, got)
	}
}

func TestCloudEventInterceptor_FailedDownstreamReleasesReservationForRetry(t *testing.T) {
	var downstreamCalls int
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		if downstreamCalls == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"backend unavailable"}`))
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_retry","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"}`))
	}))

	first := httptest.NewRecorder()
	handler.ServeHTTP(first, cloudEventRequestWithID(t, "com.test.event", "ce_retry_after_failure"))
	if first.Code != http.StatusInternalServerError {
		t.Fatalf("first status = %d, want %d", first.Code, http.StatusInternalServerError)
	}

	second := httptest.NewRecorder()
	handler.ServeHTTP(second, cloudEventRequestWithID(t, "com.test.event", "ce_retry_after_failure"))

	if downstreamCalls != 2 {
		t.Fatalf("downstream calls = %d, want 2: a failed attempt must release its CE-012 reservation so the same occurrence can be retried", downstreamCalls)
	}
	if second.Code != http.StatusCreated {
		t.Errorf("retried status = %d, want %d", second.Code, http.StatusCreated)
	}
}

func TestCloudEventInterceptor_HijackReleasesReservationForRetry(t *testing.T) {
	var downstreamCalls int
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			t.Fatal("expected the ResponseWriter passed to the handler to support http.Hijacker")
		}
		conn, _, err := hijacker.Hijack()
		if err != nil {
			t.Fatalf("hijack: %v", err)
		}
		defer conn.Close()
	}))

	first := newHijackableResponseWriter()
	handler.ServeHTTP(first, cloudEventRequestWithID(t, "com.test.event", "ce_hijack_retry"))
	if !first.hijacked {
		t.Fatal("expected the first request to hijack the connection")
	}

	second := newHijackableResponseWriter()
	handler.ServeHTTP(second, cloudEventRequestWithID(t, "com.test.event", "ce_hijack_retry"))

	if downstreamCalls != 2 {
		t.Fatalf(
			"downstream calls = %d, want 2: a passthrough (hijacked) outcome must release the CE-012 reservation so a same (source, id) retry is still forwarded",
			downstreamCalls,
		)
	}
	if !second.hijacked {
		t.Error("expected the second (retried) request to also reach and hijack the downstream handler")
	}
}

func TestCloudEventInterceptor_WithDeduplicatorNilDisablesDeduplication(t *testing.T) {
	var downstreamCalls int
	handler := CloudEventInterceptor(
		WithBridgeOptions(bridge.WithTypeMap(map[string]string{"com.test.event": "test.process"})),
		WithDeduplicator(nil),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_no_dedup","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"}`))
	}))

	for i := 0; i < 2; i++ {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, cloudEventRequestWithID(t, "com.test.event", "ce_no_dedup"))
		if rec.Code != http.StatusCreated {
			t.Fatalf("call %d status = %d, want %d", i, rec.Code, http.StatusCreated)
		}
	}
	if downstreamCalls != 2 {
		t.Errorf("downstream calls = %d, want 2: WithDeduplicator(nil) must restore pre-CE-012 behavior", downstreamCalls)
	}
}

func TestCloudEventInterceptor_WithDeduplicatorUsesInjectedStore(t *testing.T) {
	handler := CloudEventInterceptor(
		WithBridgeOptions(bridge.WithTypeMap(map[string]string{"com.test.event": "test.process"})),
		WithDeduplicator(alwaysDuplicateDeduplicator{}),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("downstream enqueue handler must not be called when the injected Deduplicator denies every reservation")
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequestWithID(t, "com.test.event", "ce_injected_dedup"))

	if rec.Code != http.StatusNoContent {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusNoContent)
	}
	if got := rec.Header().Get(HeaderDuplicateEvent); got != "true" {
		t.Errorf("%s = %q, want %q", HeaderDuplicateEvent, got, "true")
	}
}

func TestCloudEventInterceptor_InjectedDeduplicatorReceivesSemanticKey(t *testing.T) {
	store := &recordingDeduplicator{}
	const source = "https://example.com/source/with-boundary"
	const id = "event|id|with|boundary"
	want := DeduplicationKey{Source: source, ID: id}
	handler := CloudEventInterceptor(
		WithBridgeOptions(bridge.WithTypeMap(map[string]string{"com.test.event": "test.process"})),
		WithDeduplicator(store),
	)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequestWithSourceAndID(t, "com.test.event", source, id))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want implicit %d", rec.Code, http.StatusOK)
	}
	if len(store.reserved) != 1 || store.reserved[0] != want {
		t.Fatalf("Reserve keys = %#v, want [%#v]", store.reserved, want)
	}
	if len(store.committed) != 1 || store.committed[0] != want {
		t.Fatalf("Commit keys = %#v, want [%#v]", store.committed, want)
	}
	if len(store.released) != 0 {
		t.Fatalf("Release keys = %#v, want none after implicit success", store.released)
	}
}

// TestCloudEventInterceptor_SingleReturns503WhenDeduplicatorAtCapacity proves
// finding CEB-046 at the middleware boundary: when the Deduplicator reports
// ReserveAtCapacity, the single-event path refuses with a bounded JSON 503
// and never forwards the request downstream, so a duplicate is never
// enqueued without idempotency protection.
func TestCloudEventInterceptor_SingleReturns503WhenDeduplicatorAtCapacity(t *testing.T) {
	handler := CloudEventInterceptor(
		WithBridgeOptions(bridge.WithTypeMap(map[string]string{"com.test.event": "test.process"})),
		WithDeduplicator(alwaysAtCapacityDeduplicator{}),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("downstream enqueue handler must not be called when the Deduplicator is at capacity")
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, cloudEventRequestWithID(t, "com.test.event", "ce_capacity_1"))

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusServiceUnavailable)
	}
	if ct := rec.Header().Get("Content-Type"); ct != contentTypeJSON {
		t.Errorf("Content-Type = %q, want %q", ct, contentTypeJSON)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("503 body is not valid JSON: %v (body=%q)", err, rec.Body.String())
	}
	if body["error"] == "" {
		t.Errorf("503 JSON body missing bounded error message: %q", rec.Body.String())
	}
	if rec.Header().Get(HeaderDuplicateEvent) != "" {
		t.Error("a capacity refusal must not be reported as a duplicate")
	}
}

func TestCloudEventInterceptor_DifferentSourceSameIDIsNotDuplicate(t *testing.T) {
	var downstreamCalls int
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_src","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"}`))
	}))

	first := httptest.NewRecorder()
	handler.ServeHTTP(first, cloudEventRequestWithSourceAndID(t, "com.test.event", "https://one.example.com", "ce_same_id"))
	if first.Code != http.StatusCreated {
		t.Fatalf("first status = %d, want %d", first.Code, http.StatusCreated)
	}

	second := httptest.NewRecorder()
	handler.ServeHTTP(second, cloudEventRequestWithSourceAndID(t, "com.test.event", "https://other.example.com", "ce_same_id"))

	if downstreamCalls != 2 {
		t.Errorf("downstream calls = %d, want 2: a differing source must not be treated as the same CE-012 key", downstreamCalls)
	}
	if second.Code != http.StatusCreated {
		t.Errorf("second status = %d, want %d (different source is a distinct occurrence)", second.Code, http.StatusCreated)
	}
}

// TestCloudEventInterceptor_DeduplicationCapacityRefusesNewReservationWith503
// proves finding CEB-046 end-to-end through the default MemoryDeduplicator:
// with capacity 1, a first occurrence commits, a distinct second occurrence
// is refused with a bounded 503 (never enqueued), and the first occurrence
// remains suppressed as a duplicate rather than being evicted to make room.
func TestCloudEventInterceptor_DeduplicationCapacityRefusesNewReservationWith503(t *testing.T) {
	var downstreamCalls int
	handler := CloudEventInterceptor(
		WithBridgeOptions(bridge.WithTypeMap(map[string]string{"com.test.event": "test.process"})),
		WithDeduplicationCapacity(1),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_cap","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"}`))
	}))

	// "ce_cap_a" commits and fills the single-slot store.
	first := httptest.NewRecorder()
	handler.ServeHTTP(first, cloudEventRequestWithID(t, "com.test.event", "ce_cap_a"))
	if first.Code != http.StatusCreated {
		t.Fatalf("first status = %d, want %d", first.Code, http.StatusCreated)
	}

	// A distinct "ce_cap_b" cannot be admitted without evicting the still-
	// valid "ce_cap_a"; the store refuses with a bounded 503 and does not
	// enqueue.
	second := httptest.NewRecorder()
	handler.ServeHTTP(second, cloudEventRequestWithID(t, "com.test.event", "ce_cap_b"))
	if second.Code != http.StatusServiceUnavailable {
		t.Fatalf("at-capacity status = %d, want %d", second.Code, http.StatusServiceUnavailable)
	}
	if downstreamCalls != 1 {
		t.Fatalf("downstream calls = %d, want 1: an at-capacity request must not be forwarded", downstreamCalls)
	}

	// "ce_cap_a" was not evicted: retrying it is still suppressed as a
	// duplicate.
	retry := httptest.NewRecorder()
	handler.ServeHTTP(retry, cloudEventRequestWithID(t, "com.test.event", "ce_cap_a"))
	if retry.Code != http.StatusNoContent {
		t.Errorf("retried committed status = %d, want %d (must not be evicted)", retry.Code, http.StatusNoContent)
	}
	if got := retry.Header().Get(HeaderDuplicateEvent); got != "true" {
		t.Errorf("%s = %q, want %q", HeaderDuplicateEvent, got, "true")
	}
	if downstreamCalls != 1 {
		t.Errorf("downstream calls = %d, want 1: the committed occurrence must stay suppressed", downstreamCalls)
	}
}

// TestCloudEventInterceptor_FlushedSuccessCommitsReservation proves finding
// CEB-047: when the downstream handler flushes a final 2xx response (a
// passthrough that is not a protocol takeover), the CE-012 reservation is
// committed, so an identical later occurrence is suppressed as a duplicate.
func TestCloudEventInterceptor_FlushedSuccessCommitsReservation(t *testing.T) {
	var downstreamCalls int
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_flush","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"}`))
		w.(http.Flusher).Flush()
	}))

	first := newFlushableResponseWriter()
	handler.ServeHTTP(first, cloudEventRequestWithID(t, "com.test.event", "ce_flush_commit"))
	if got := first.finalCode(); got != http.StatusCreated {
		t.Fatalf("first status = %d, want %d", got, http.StatusCreated)
	}
	if first.flushes != 1 {
		t.Fatalf("flush calls = %d, want 1", first.flushes)
	}

	second := newFlushableResponseWriter()
	handler.ServeHTTP(second, cloudEventRequestWithID(t, "com.test.event", "ce_flush_commit"))

	if downstreamCalls != 1 {
		t.Errorf("downstream calls = %d, want 1: a flushed 2xx must commit the reservation so the duplicate is suppressed", downstreamCalls)
	}
	if got := second.finalCode(); got != http.StatusNoContent {
		t.Errorf("duplicate status = %d, want %d", got, http.StatusNoContent)
	}
	if got := second.finalHeader().Get(HeaderDuplicateEvent); got != "true" {
		t.Errorf("%s = %q, want %q", HeaderDuplicateEvent, got, "true")
	}
}

// TestCloudEventInterceptor_FlushWithoutFinalStatusReleasesReservation proves
// CEB-047's no-final-status rule: a bare Flush still sends an implicit 200 to
// the client, but cannot confirm downstream enqueue success and therefore
// releases the reservation for an identical retry.
func TestCloudEventInterceptor_FlushWithoutFinalStatusReleasesReservation(t *testing.T) {
	var downstreamCalls int
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		w.(http.Flusher).Flush()
	}))

	first := newFlushableResponseWriter()
	handler.ServeHTTP(first, cloudEventRequestWithID(t, "com.test.event", "ce_bare_flush_release"))
	if got := first.finalCode(); got != http.StatusOK {
		t.Fatalf("first status = %d, want implicit %d", got, http.StatusOK)
	}

	second := newFlushableResponseWriter()
	handler.ServeHTTP(second, cloudEventRequestWithID(t, "com.test.event", "ce_bare_flush_release"))

	if downstreamCalls != 2 {
		t.Errorf("downstream calls = %d, want 2: a Flush without a previously observed final status must release the reservation", downstreamCalls)
	}
	if got := second.finalHeader().Get(HeaderDuplicateEvent); got != "" {
		t.Errorf("%s = %q, want empty on admitted retry", HeaderDuplicateEvent, got)
	}
}

func TestCloudEventInterceptor_NormalReturnImplicitOKCommitsReservation(t *testing.T) {
	var downstreamCalls int
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		downstreamCalls++
	}))

	first := httptest.NewRecorder()
	handler.ServeHTTP(first, cloudEventRequestWithID(t, "com.test.event", "ce_implicit_ok_commit"))
	if first.Code != http.StatusOK {
		t.Fatalf("first status = %d, want implicit %d", first.Code, http.StatusOK)
	}

	second := httptest.NewRecorder()
	handler.ServeHTTP(second, cloudEventRequestWithID(t, "com.test.event", "ce_implicit_ok_commit"))

	if downstreamCalls != 1 {
		t.Errorf("downstream calls = %d, want 1: a normal implicit-200 return must commit the reservation", downstreamCalls)
	}
	if second.Code != http.StatusNoContent {
		t.Errorf("duplicate status = %d, want %d", second.Code, http.StatusNoContent)
	}
	if got := second.Header().Get(HeaderDuplicateEvent); got != "true" {
		t.Errorf("%s = %q, want %q", HeaderDuplicateEvent, got, "true")
	}
}

func TestCloudEventInterceptor_PanicReleasesReservation(t *testing.T) {
	var downstreamCalls int
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		if downstreamCalls == 1 {
			panic("downstream failure")
		}
		w.WriteHeader(http.StatusCreated)
	}))

	func() {
		defer func() {
			if recovered := recover(); recovered == nil {
				t.Fatal("first downstream call did not panic")
			}
		}()
		handler.ServeHTTP(
			httptest.NewRecorder(),
			cloudEventRequestWithID(t, "com.test.event", "ce_panic_release"),
		)
	}()

	second := httptest.NewRecorder()
	handler.ServeHTTP(second, cloudEventRequestWithID(t, "com.test.event", "ce_panic_release"))
	if downstreamCalls != 2 {
		t.Fatalf("downstream calls = %d, want 2: panic must release the reservation for retry", downstreamCalls)
	}
	if second.Code != http.StatusCreated {
		t.Errorf("retry status = %d, want %d", second.Code, http.StatusCreated)
	}
}

// TestCloudEventInterceptor_HijackReleasesReservation proves finding CEB-047's
// takeover half: a hijacked connection is a protocol takeover with no
// trustworthy final status, so the CE-012 reservation is released and an
// identical retry is admitted rather than being permanently suppressed.
func TestCloudEventInterceptor_HijackReleasesReservation(t *testing.T) {
	var downstreamCalls int
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Fatalf("hijack: %v", err)
		}
		_ = conn.Close()
	}))

	first := newHijackableResponseWriter()
	handler.ServeHTTP(first, cloudEventRequestWithID(t, "com.test.event", "ce_hijack_release"))
	if !first.hijacked {
		t.Fatal("expected the first request to hijack")
	}

	second := newHijackableResponseWriter()
	handler.ServeHTTP(second, cloudEventRequestWithID(t, "com.test.event", "ce_hijack_release"))

	if downstreamCalls != 2 {
		t.Errorf("downstream calls = %d, want 2: a protocol takeover must release the reservation so a retry is admitted", downstreamCalls)
	}
	if !second.hijacked {
		t.Error("expected the retry to reach downstream and hijack again")
	}
}

func TestCloudEventInterceptor_SwitchingProtocolsReleasesReservation(t *testing.T) {
	var downstreamCalls int
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		w.WriteHeader(http.StatusSwitchingProtocols)
	}))

	for i := 0; i < 2; i++ {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, cloudEventRequestWithID(t, "com.test.event", "ce_switching_protocols_release"))
		if rec.Code != http.StatusSwitchingProtocols {
			t.Fatalf("call %d status = %d, want %d", i, rec.Code, http.StatusSwitchingProtocols)
		}
		if got := rec.Header().Get(HeaderDuplicateEvent); got != "" {
			t.Fatalf("call %d %s = %q, want empty on admitted retry", i, HeaderDuplicateEvent, got)
		}
	}
	if downstreamCalls != 2 {
		t.Fatalf("downstream calls = %d, want 2: 101 protocol takeover must release the reservation", downstreamCalls)
	}
}

func TestCloudEventInterceptor_ObservedSuccessThenHijackReleasesReservation(t *testing.T) {
	var downstreamCalls int
	handler := interceptorForType("com.test.event", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		w.WriteHeader(http.StatusOK)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Fatalf("hijack: %v", err)
		}
		_ = conn.Close()
	}))

	for i := 0; i < 2; i++ {
		writer := newHijackableResponseWriter()
		handler.ServeHTTP(writer, cloudEventRequestWithID(t, "com.test.event", "ce_observed_success_hijack_release"))
		if !writer.hijacked {
			t.Fatalf("call %d did not hijack", i)
		}
		if got := writer.finalCode(); got != http.StatusOK {
			t.Fatalf("call %d status = %d, want %d", i, got, http.StatusOK)
		}
		if got := writer.finalHeader().Get(HeaderDuplicateEvent); got != "" {
			t.Fatalf("call %d %s = %q, want empty on admitted retry", i, HeaderDuplicateEvent, got)
		}
	}
	if downstreamCalls != 2 {
		t.Fatalf("downstream calls = %d, want 2: hijack must override an observed 2xx and release the reservation", downstreamCalls)
	}
}

func TestCloudEventInterceptor_DeduplicationTTLExpiryAllowsRetry(t *testing.T) {
	var downstreamCalls int
	handler := CloudEventInterceptor(
		WithBridgeOptions(bridge.WithTypeMap(map[string]string{"com.test.event": "test.process"})),
		WithDeduplicationTTL(time.Millisecond),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downstreamCalls++
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_ttl","type":"test.process","queue":"default","state":"available","created_at":"2026-08-03T06:30:02.123456789Z"}`))
	}))

	first := httptest.NewRecorder()
	handler.ServeHTTP(first, cloudEventRequestWithID(t, "com.test.event", "ce_ttl_expiry"))
	if first.Code != http.StatusCreated {
		t.Fatalf("first status = %d, want %d", first.Code, http.StatusCreated)
	}

	time.Sleep(5 * time.Millisecond)

	second := httptest.NewRecorder()
	handler.ServeHTTP(second, cloudEventRequestWithID(t, "com.test.event", "ce_ttl_expiry"))

	if second.Code != http.StatusCreated {
		t.Errorf("post-expiry status = %d, want %d", second.Code, http.StatusCreated)
	}
	if downstreamCalls != 2 {
		t.Errorf("downstream calls = %d, want 2: an expired TTL must allow the same occurrence to be reprocessed", downstreamCalls)
	}
}
