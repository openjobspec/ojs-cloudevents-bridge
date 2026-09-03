package middleware

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/openjobspec/ojs-cloudevents-bridge/bridge"
)

func TestOJSHTTPEnqueueRequestPreservesBridgeFields(t *testing.T) {
	wire := toOJSHTTPEnqueueRequest(&bridge.EnqueueRequest{
		Type:  "billing.process",
		Args:  map[string]any{"amount": json.Number("9007199254740993")},
		Queue: "critical",
		Meta:  map[string]any{"trace_id": "trace_123"},
	})

	body, err := json.Marshal(wire)
	if err != nil {
		t.Fatalf("marshal wire request: %v", err)
	}
	const want = `{"type":"billing.process","args":[{"amount":9007199254740993}],"queue":"critical","meta":{"trace_id":"trace_123"}}`
	if got := string(body); got != want {
		t.Fatalf("wire JSON = %s, want %s", got, want)
	}
}

func TestBackendStyleEnqueueValidationRejectsLegacyArgsShapes(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		wantErr bool
	}{
		{name: "missing args", body: `{"type":"billing.process"}`, wantErr: true},
		{name: "null args", body: `{"type":"billing.process","args":null}`, wantErr: true},
		{name: "object args", body: `{"type":"billing.process","args":{"amount":100}}`, wantErr: true},
		{name: "empty args array", body: `{"type":"billing.process","args":[]}`},
		{name: "wrapped data object", body: `{"type":"billing.process","args":[{"amount":100}]}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateBackendStyleEnqueueRequest([]byte(tt.body))
			if tt.wantErr && err == nil {
				t.Fatal("validation succeeded, want error")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("validation failed: %v", err)
			}
		})
	}
}

func TestCloudEventInterceptor_RewritesExactOJSHTTPShape(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{
			name: "nil data becomes empty args",
			body: `{"specversion":"1.0","id":"ce_empty","type":"com.test.event","source":"https://example.com"}`,
			want: `{"type":"billing.process","args":[],"meta":{"trigger_event_id":"ce_empty","trigger_source":"https://example.com"}}`,
		},
		{
			name: "explicit null data becomes empty args",
			body: `{"specversion":"1.0","id":"ce_null","type":"com.test.event","source":"https://example.com","datacontenttype":"application/json","data":null}`,
			want: `{"type":"billing.process","args":[],"meta":{"trigger_event_id":"ce_null","trigger_source":"https://example.com"}}`,
		},
		{
			name: "empty data object remains one argument",
			body: `{"specversion":"1.0","id":"ce_object","type":"com.test.event","source":"https://example.com","datacontenttype":"application/json","data":{}}`,
			want: `{"type":"billing.process","args":[{}],"meta":{"trigger_event_id":"ce_object","trigger_source":"https://example.com"}}`,
		},
		{
			name: "data object becomes one argument",
			body: `{"specversion":"1.0","id":"ce_data","type":"com.test.event","source":"https://example.com","datacontenttype":"application/json","data":{"amount":100,"currency":"usd"}}`,
			want: `{"type":"billing.process","args":[{"amount":100,"currency":"usd"}],"meta":{"trigger_event_id":"ce_data","trigger_source":"https://example.com"}}`,
		},
		{
			name: "large number remains exact",
			body: `{"specversion":"1.0","id":"ce_numeric","type":"com.test.event","source":"https://example.com","datacontenttype":"application/json","data":{"account_id":9007199254740993}}`,
			want: `{"type":"billing.process","args":[{"account_id":9007199254740993}],"meta":{"trigger_event_id":"ce_numeric","trigger_source":"https://example.com"}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := CloudEventInterceptor(
				WithBridgeOptions(bridge.WithTypeMap(map[string]string{
					"com.test.event": "billing.process",
				})),
			)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body bytes.Buffer
				if _, err := body.ReadFrom(r.Body); err != nil {
					t.Fatalf("read rewritten body: %v", err)
				}
				if err := validateBackendStyleEnqueueRequest(body.Bytes()); err != nil {
					t.Fatalf("backend-style validation failed: %v", err)
				}
				if got := body.String(); got != tt.want {
					t.Errorf("rewritten JSON = %s, want %s", got, tt.want)
				}
				w.WriteHeader(http.StatusAccepted)
			}))

			req := httptest.NewRequest(http.MethodPost, "/ojs/v1/jobs", bytes.NewBufferString(tt.body))
			req.Header.Set("Content-Type", contentTypeCE)
			rec := httptest.NewRecorder()

			handler.ServeHTTP(rec, req)

			if rec.Code != http.StatusAccepted {
				t.Errorf("status = %d, want %d", rec.Code, http.StatusAccepted)
			}
		})
	}
}

// validateBackendStyleEnqueueRequest mirrors the backend-common enqueue
// boundary: args must be present, non-null, and decode as a JSON array.
func validateBackendStyleEnqueueRequest(body []byte) error {
	var request struct {
		Type string          `json:"type"`
		Args json.RawMessage `json:"args"`
	}
	if err := json.Unmarshal(body, &request); err != nil {
		return err
	}
	if request.Type == "" {
		return fmt.Errorf("type is required")
	}
	if request.Args == nil || bytes.Equal(request.Args, []byte("null")) {
		return fmt.Errorf("args is required")
	}
	var args []json.RawMessage
	if err := json.Unmarshal(request.Args, &args); err != nil {
		return fmt.Errorf("args must be an array: %w", err)
	}
	return nil
}

func validateBackendStyleBatchEnqueueRequest(body []byte) error {
	var request struct {
		Jobs []json.RawMessage `json:"jobs"`
	}
	if err := json.Unmarshal(body, &request); err != nil {
		return err
	}
	if len(request.Jobs) == 0 {
		return fmt.Errorf("jobs is required")
	}
	for index, job := range request.Jobs {
		if err := validateBackendStyleEnqueueRequest(job); err != nil {
			return fmt.Errorf("job %d: %w", index, err)
		}
	}
	return nil
}
