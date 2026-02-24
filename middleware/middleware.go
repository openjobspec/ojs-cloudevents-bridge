// Package middleware provides HTTP middleware for CloudEvents ↔ OJS interoperability.
package middleware

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"

	cloudevents "github.com/cloudevents/sdk-go/v2/event"
	"github.com/openjobspec/ojs-cloudevents-bridge/bridge"
)

const (
	contentTypeCE = "application/cloudevents+json"
)

// Option configures the middleware.
type Option func(*middlewareConfig)

type middlewareConfig struct {
	bridgeOpts []bridge.Option
}

// WithBridgeOptions passes options to the underlying bridge functions.
func WithBridgeOptions(opts ...bridge.Option) Option {
	return func(c *middlewareConfig) { c.bridgeOpts = opts }
}

// CloudEventInterceptor returns HTTP middleware that intercepts incoming CloudEvents
// (Content-Type: application/cloudevents+json), converts them to OJS enqueue requests,
// and forwards them to the next handler as standard OJS JSON requests.
//
// Non-CloudEvent requests pass through unmodified.
func CloudEventInterceptor(opts ...Option) func(http.Handler) http.Handler {
	cfg := &middlewareConfig{}
	for _, o := range opts {
		o(cfg)
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Content-Type") != contentTypeCE {
				next.ServeHTTP(w, r)
				return
			}

			body, err := io.ReadAll(r.Body)
			r.Body.Close()
			if err != nil {
				http.Error(w, `{"error":"failed to read request body"}`, http.StatusBadRequest)
				return
			}

			var ce cloudevents.Event
			if err := json.Unmarshal(body, &ce); err != nil {
				http.Error(w, `{"error":"invalid CloudEvent"}`, http.StatusBadRequest)
				return
			}

			req, err := bridge.CloudEventToJob(ce, cfg.bridgeOpts...)
			if err != nil {
				http.Error(w, `{"error":"`+err.Error()+`"}`, http.StatusBadRequest)
				return
			}

			ojsBody, err := json.Marshal(req)
			if err != nil {
				http.Error(w, `{"error":"failed to marshal OJS request"}`, http.StatusInternalServerError)
				return
			}

			// Replace request body and content type with OJS JSON
			r.Body = io.NopCloser(bytes.NewReader(ojsBody))
			r.ContentLength = int64(len(ojsBody))
			r.Header.Set("Content-Type", "application/json")

			// Capture the response to wrap it back as a CloudEvent
			rec := &responseRecorder{
				ResponseWriter: w,
				body:           &bytes.Buffer{},
				statusCode:     http.StatusOK,
			}
			next.ServeHTTP(rec, r)

			// If the downstream handler succeeded, wrap the response as a CloudEvent
			if rec.statusCode >= 200 && rec.statusCode < 300 {
				var jobResponse map[string]any
				if err := json.Unmarshal(rec.body.Bytes(), &jobResponse); err == nil {
					responseCE := cloudevents.New("1.0")
					responseCE.SetType("org.openjobspec.job.enqueued")
					responseCE.SetSource(ce.Source())
					responseCE.SetDataContentType("application/json")
					_ = responseCE.SetData("application/json", jobResponse)

					w.Header().Set("Content-Type", contentTypeCE)
					w.WriteHeader(rec.statusCode)
					respBytes, _ := json.Marshal(responseCE)
					w.Write(respBytes)
					return
				}
			}

			// Fallback: write the captured response as-is
			w.WriteHeader(rec.statusCode)
			w.Write(rec.body.Bytes())
		})
	}
}

// responseRecorder captures the response from the next handler.
type responseRecorder struct {
	http.ResponseWriter
	body       *bytes.Buffer
	statusCode int
	written    bool
}

func (r *responseRecorder) WriteHeader(code int) {
	r.statusCode = code
	r.written = true
}

func (r *responseRecorder) Write(b []byte) (int, error) {
	return r.body.Write(b)
}

