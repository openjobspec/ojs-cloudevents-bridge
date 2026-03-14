// Package middleware — webhook_signature.go provides HMAC-SHA256 webhook signature
// verification for OJS CloudEvents bridge.
package middleware

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"time"
)

const (
	HeaderSignature = "X-OJS-Signature-256"
	HeaderTimestamp  = "X-OJS-Timestamp"
	DefaultMaxAge   = 5 * time.Minute
)

// WebhookSigner computes and verifies HMAC-SHA256 signatures for webhook payloads.
type WebhookSigner struct {
	secret []byte
}

// NewWebhookSigner creates a new WebhookSigner with the given secret.
func NewWebhookSigner(secret []byte) *WebhookSigner {
	return &WebhookSigner{secret: secret}
}

// Sign computes the HMAC-SHA256 of payload and returns the hex-encoded signature.
func (s *WebhookSigner) Sign(payload []byte) string {
	mac := hmac.New(sha256.New, s.secret)
	mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}

// Verify checks that signature is a valid HMAC-SHA256 hex digest of payload.
func (s *WebhookSigner) Verify(payload []byte, signature string) bool {
	sigBytes, err := hex.DecodeString(signature)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, s.secret)
	mac.Write(payload)
	return hmac.Equal(sigBytes, mac.Sum(nil))
}

// SignWithTimestamp creates a signing payload by prepending the RFC 3339 timestamp
// to the raw payload, then returns the hex signature and the timestamp string.
func (s *WebhookSigner) SignWithTimestamp(payload []byte, timestamp time.Time) (signature string, ts string) {
	ts = timestamp.UTC().Format(time.RFC3339)
	signingPayload := append([]byte(ts), payload...)
	signature = s.Sign(signingPayload)
	return signature, ts
}

// VerifyWithTimestamp parses the timestamp string, rejects payloads older than
// maxAge, reconstructs the signing payload, and performs constant-time verification.
func (s *WebhookSigner) VerifyWithTimestamp(payload []byte, signature string, timestamp string, maxAge time.Duration) bool {
	ts, err := time.Parse(time.RFC3339, timestamp)
	if err != nil {
		return false
	}
	if time.Since(ts) > maxAge {
		return false
	}
	signingPayload := append([]byte(timestamp), payload...)
	return s.Verify(signingPayload, signature)
}

// SigningMiddleware returns HTTP middleware that verifies incoming webhook
// requests carry a valid HMAC-SHA256 signature and a fresh timestamp.
//
// It reads X-OJS-Signature-256 and X-OJS-Timestamp from the request headers,
// verifies the signature against the body, and returns 401 Unauthorized on
// failure. On success the request body is reset so downstream handlers can
// read it normally.
func SigningMiddleware(signer *WebhookSigner) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			sig := r.Header.Get(HeaderSignature)
			ts := r.Header.Get(HeaderTimestamp)
			if sig == "" || ts == "" {
				http.Error(w, fmt.Sprintf(`{"error":"missing %s or %s header"}`, HeaderSignature, HeaderTimestamp), http.StatusUnauthorized)
				return
			}

			body, err := io.ReadAll(r.Body)
			r.Body.Close()
			if err != nil {
				http.Error(w, `{"error":"failed to read request body"}`, http.StatusBadRequest)
				return
			}

			if !signer.VerifyWithTimestamp(body, sig, ts, DefaultMaxAge) {
				http.Error(w, `{"error":"invalid or expired webhook signature"}`, http.StatusUnauthorized)
				return
			}

			// Re-set the body so the next handler can read it.
			r.Body = io.NopCloser(bytes.NewReader(body))
			r.ContentLength = int64(len(body))

			next.ServeHTTP(w, r)
		})
	}
}
