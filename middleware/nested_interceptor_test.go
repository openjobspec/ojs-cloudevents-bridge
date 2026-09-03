package middleware

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/openjobspec/ojs-cloudevents-bridge/bridge"
)

func TestCloudEventInterceptor_NestedInterceptorsConvertExactlyOnce(t *testing.T) {
	const (
		eventType = "com.nested.event"
		source    = "https://nested.example.com"
	)

	requests := []struct {
		name       string
		batch      bool
		wantData   map[string]any
		newRequest func(*testing.T) *http.Request
	}{
		{
			name:     "structured single with stray binary headers",
			wantData: map[string]any{"key": "value"},
			newRequest: func(t *testing.T) *http.Request {
				req := cloudEventRequestWithSourceAndID(t, eventType, source, "evt-nested-structured")
				addStrayCloudEventHeaders(req, eventType, source, "evt-nested-structured")
				return req
			},
		},
		{
			name:     "structured batch with stray binary headers",
			batch:    true,
			wantData: map[string]any{"kind": "batch"},
			newRequest: func(t *testing.T) *http.Request {
				req := batchRequest(t, []any{
					batchCloudEvent("evt-nested-batch", eventType, source, map[string]any{"kind": "batch"}),
				})
				addStrayCloudEventHeaders(req, eventType, source, "evt-nested-batch")
				return req
			},
		},
		{
			name:     "binary single",
			wantData: map[string]any{"kind": "binary"},
			newRequest: func(t *testing.T) *http.Request {
				req := binaryCloudEventRequest(
					t,
					eventType,
					source,
					"evt-nested-binary",
					"application/json",
					[]byte(`{"kind":"binary"}`),
					nil,
				)
				addPreservedAndExtensionHeaders(req)
				return req
			},
		},
	}

	stores := []struct {
		name    string
		options func() (outer, inner []Option)
	}{
		{
			name: "shared dedup store",
			options: func() ([]Option, []Option) {
				shared := NewMemoryDeduplicator(time.Hour, 100)
				return []Option{WithDeduplicator(shared)}, []Option{WithDeduplicator(shared)}
			},
		},
		{
			name: "separate dedup stores",
			options: func() ([]Option, []Option) {
				return []Option{WithDeduplicator(NewMemoryDeduplicator(time.Hour, 100))},
					[]Option{WithDeduplicator(NewMemoryDeduplicator(time.Hour, 100))}
			},
		},
	}

	for _, requestCase := range requests {
		for _, storeCase := range stores {
			t.Run(requestCase.name+"/"+storeCase.name, func(t *testing.T) {
				var downstreamCalls int
				terminal := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					downstreamCalls++
					assertConvertedRequestTransport(t, r)

					body, err := io.ReadAll(r.Body)
					if err != nil {
						t.Fatalf("read converted request: %v", err)
					}
					if r.ContentLength != int64(len(body)) {
						t.Errorf("ContentLength = %d, want %d", r.ContentLength, len(body))
					}
					assertConvertedRequestBody(t, body, requestCase.batch, requestCase.wantData)
					w.WriteHeader(http.StatusAccepted)
				})

				outerOptions, innerOptions := storeCase.options()
				bridgeOptions := WithBridgeOptions(bridge.WithTypeMap(map[string]string{
					eventType: "test.process",
				}))
				outerOptions = append([]Option{bridgeOptions}, outerOptions...)
				innerOptions = append([]Option{bridgeOptions}, innerOptions...)

				handler := CloudEventInterceptor(outerOptions...)(
					CloudEventInterceptor(innerOptions...)(terminal),
				)
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, requestCase.newRequest(t))

				if rec.Code != http.StatusAccepted {
					t.Errorf("status = %d, want %d", rec.Code, http.StatusAccepted)
				}
				if downstreamCalls != 1 {
					t.Errorf("downstream enqueue calls = %d, want exactly 1", downstreamCalls)
				}
			})
		}
	}
}

func addStrayCloudEventHeaders(req *http.Request, eventType, source, id string) {
	req.Header.Set(headerCESpecVersion, "1.0")
	req.Header.Set(headerCEID, id)
	req.Header.Set(headerCEType, eventType)
	req.Header.Set(headerCESource, source)
	addPreservedAndExtensionHeaders(req)
}

func addPreservedAndExtensionHeaders(req *http.Request) {
	req.Header.Set("Ce-Traceparent", "cloud-event-extension")
	req.Header.Set("Authorization", "Bearer test-token")
	req.Header.Set("X-Request-ID", "request-nested-123")
	req.Header.Set("Trailer", "Ce-Trailerext, X-Trace-Trailer")
	req.Trailer = http.Header{
		"Ce-Trailerext":   []string{"consumed-extension"},
		"X-Trace-Trailer": []string{"preserved-trailer"},
	}
}

func assertConvertedRequestTransport(t *testing.T, r *http.Request) {
	t.Helper()
	for name := range r.Header {
		if isCloudEventHeaderName(name) {
			t.Errorf("forwarded header %q must be removed after CloudEvent conversion", name)
		}
	}
	for name := range r.Trailer {
		if isCloudEventHeaderName(name) {
			t.Errorf("forwarded trailer %q must be removed after CloudEvent conversion", name)
		}
	}
	if got := r.Header.Get("Content-Type"); got != contentTypeJSON {
		t.Errorf("Content-Type = %q, want %q", got, contentTypeJSON)
	}
	if got := r.Header.Get("Authorization"); got != "Bearer test-token" {
		t.Errorf("Authorization = %q, want preserved", got)
	}
	if got := r.Header.Get("X-Request-ID"); got != "request-nested-123" {
		t.Errorf("X-Request-ID = %q, want preserved", got)
	}
	if got := r.Header.Get("Trailer"); got != "X-Trace-Trailer" {
		t.Errorf("Trailer = %q, want only X-Trace-Trailer", got)
	}
	if got := r.Trailer.Get("X-Trace-Trailer"); got != "preserved-trailer" {
		t.Errorf("X-Trace-Trailer = %q, want preserved", got)
	}
}

func assertConvertedRequestBody(t *testing.T, body []byte, batch bool, wantData map[string]any) {
	t.Helper()
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("decode converted request: %v", err)
	}
	if batch {
		jobs, ok := payload["jobs"].([]any)
		if !ok || len(jobs) != 1 {
			t.Fatalf("jobs = %#v, want one batch enqueue job", payload["jobs"])
		}
		job, ok := jobs[0].(map[string]any)
		if !ok {
			t.Fatalf("jobs[0] = %#v, want object", jobs[0])
		}
		if got := job["type"]; got != "test.process" {
			t.Errorf("jobs[0].type = %#v, want test.process", got)
		}
		assertSingleConvertedArgs(t, job, wantData)
		return
	}

	if _, doubleConverted := payload["jobs"]; doubleConverted {
		t.Fatalf("single enqueue body was double-converted from a batch: %s", strings.TrimSpace(string(body)))
	}
	if got := payload["type"]; got != "test.process" {
		t.Errorf("type = %#v, want test.process (body=%s)", got, strings.TrimSpace(string(body)))
	}
	assertSingleConvertedArgs(t, payload, wantData)
}

func assertSingleConvertedArgs(t *testing.T, job map[string]any, wantData map[string]any) {
	t.Helper()
	args, ok := job["args"].([]any)
	if !ok || len(args) != 1 {
		t.Fatalf("args = %#v, want one original CloudEvent data object", job["args"])
	}
	if !reflect.DeepEqual(args[0], wantData) {
		t.Errorf("args[0] = %#v, want exact original data %#v (request was double-converted)", args[0], wantData)
	}
}
