package middleware

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/openjobspec/ojs-cloudevents-bridge/bridge"
)

func TestCloudEventInterceptor_PassThrough(t *testing.T) {
	called := false
	handler := CloudEventInterceptor()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		if ct := r.Header.Get("Content-Type"); ct != "application/json" {
			t.Errorf("Content-Type = %q, want application/json", ct)
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"ok":true}`))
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
}

func TestCloudEventInterceptor_ConvertsCE(t *testing.T) {
	typeMap := map[string]string{
		"com.stripe.charge.succeeded": "billing.process_charge",
	}
	opts := WithBridgeOptions(bridge.WithTypeMap(typeMap))

	var receivedBody map[string]any
	handler := CloudEventInterceptor(opts)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if ct := r.Header.Get("Content-Type"); ct != "application/json" {
			t.Errorf("Content-Type after conversion = %q, want application/json", ct)
		}
		body, _ := io.ReadAll(r.Body)
		json.Unmarshal(body, &receivedBody)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		w.Write([]byte(`{"id":"job_123","type":"billing.process_charge","state":"available"}`))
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


