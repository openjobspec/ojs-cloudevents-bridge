package middleware

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"strings"
)

const (
	// HeaderSignature is the legacy webhook signature header, carrying a bare
	// hex-encoded HMAC-SHA256 digest.
	//
	// Deprecated: this is the legacy (pre-spec) header, retained for backward
	// compatibility. New integrations should use HeaderSpecSignature.
	HeaderSignature = "X-OJS-Signature-256"

	// HeaderTimestamp carries the webhook timestamp used in signing, shared
	// by both the OJS spec format (Unix seconds) and the legacy format
	// (RFC 3339).
	HeaderTimestamp = "X-OJS-Timestamp"

	// HeaderSpecSignature is the OJS spec webhook signature header, carrying
	// a "sha256=<hex>" prefixed HMAC-SHA256 digest.
	HeaderSpecSignature = "X-OJS-Signature"

	// DefaultSigningMaxBodyBytes bounds how large an unauthenticated webhook
	// request body SigningMiddleware will buffer in memory in order to
	// verify its signature — necessarily before that signature has been
	// checked. It is deliberately conservative (matching
	// DefaultMaxBodyBytes) since webhook endpoints are exposed to the
	// public internet.
	DefaultSigningMaxBodyBytes = 1 << 20 // 1 MiB
)

// SigningOption configures SigningMiddlewareWithOptions.
type SigningOption func(*signingConfig)

type signingConfig struct {
	maxBodyBytes int64
}

// WithSigningMaxBodyBytes overrides SigningMiddlewareWithOptions' default
// maximum webhook request body size (DefaultSigningMaxBodyBytes).
// Non-positive values are ignored and the current limit is kept.
func WithSigningMaxBodyBytes(n int64) SigningOption {
	return func(c *signingConfig) {
		if n > 0 {
			c.maxBodyBytes = n
		}
	}
}

// SigningMiddleware returns HTTP middleware that verifies incoming webhook
// requests carry a valid HMAC-SHA256 signature and a fresh timestamp, using
// DefaultSigningMaxBodyBytes as a conservative default body size limit. It
// is equivalent to SigningMiddlewareWithOptions(signer) with no options; use
// SigningMiddlewareWithOptions (e.g. with WithSigningMaxBodyBytes) to
// configure that limit.
//
// It reads X-OJS-Timestamp along with either signature header and returns
// 401 Unauthorized on failure. On success the request body is reset so
// downstream handlers can read it normally.
//
// The OJS spec webhook format is preferred: when X-OJS-Signature is present,
// it is verified as "sha256=<hex>" signed over "<unix-seconds-timestamp>.<body>".
// Otherwise the legacy X-OJS-Signature-256 format is used as a fallback,
// verified as a bare hex digest signed over "<rfc3339-timestamp><body>". Both
// formats apply the exact same symmetric, inclusive freshness window.
func SigningMiddleware(signer *WebhookSigner) func(http.Handler) http.Handler {
	return SigningMiddlewareWithOptions(signer)
}

// SigningMiddlewareWithOptions is the configurable variant of
// SigningMiddleware. See SigningMiddleware for the verification behavior;
// SigningOption values (e.g. WithSigningMaxBodyBytes) additionally configure
// how large an unauthenticated request body it will read while computing
// the signature to verify.
func SigningMiddlewareWithOptions(signer *WebhookSigner, opts ...SigningOption) func(http.Handler) http.Handler {
	cfg := &signingConfig{maxBodyBytes: DefaultSigningMaxBodyBytes}
	for _, o := range opts {
		o(cfg)
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ts := r.Header.Get(HeaderTimestamp)
			specSignatureHeaders := r.Header.Values(HeaderSpecSignature)
			specSignaturePresent := len(specSignatureHeaders) > 0
			specSig, specSigValid := joinSpecSignatureHeaders(specSignatureHeaders)
			legacySig := r.Header.Get(HeaderSignature)

			if ts == "" || (!specSignaturePresent && legacySig == "") {
				_ = writeJSONError(w, http.StatusUnauthorized, fmt.Sprintf(
					"missing %s or %s/%s header",
					HeaderTimestamp, HeaderSpecSignature, HeaderSignature,
				))
				return
			}
			if specSignaturePresent && !specSigValid {
				_ = writeJSONError(w, http.StatusUnauthorized, "invalid or expired webhook signature")
				return
			}

			body, failure := readBoundedBody(w, r, cfg.maxBodyBytes)
			if failure != nil {
				_ = writeJSONError(w, failure.statusCode, failure.message)
				return
			}

			var verified bool
			if specSignaturePresent {
				verified = signer.VerifySpec(body, specSig, ts, DefaultMaxAge)
			} else {
				verified = signer.VerifyWithTimestamp(body, legacySig, ts, DefaultMaxAge)
			}
			if !verified {
				_ = writeJSONError(w, http.StatusUnauthorized, "invalid or expired webhook signature")
				return
			}

			r.Body = io.NopCloser(bytes.NewReader(body))
			r.ContentLength = int64(len(body))

			next.ServeHTTP(w, r)
		})
	}
}

func joinSpecSignatureHeaders(values []string) (string, bool) {
	if len(values) == 0 {
		return "", false
	}

	totalBytes := len(values) - 1
	candidateCount := 0
	for _, value := range values {
		if len(value) > maxSpecSignatureHeaderBytes-totalBytes {
			return "", false
		}
		totalBytes += len(value)
		candidateCount += strings.Count(value, ",") + 1
		if candidateCount > maxSpecSignatureCandidates {
			return "", false
		}
	}
	if totalBytes > maxSpecSignatureHeaderBytes {
		return "", false
	}
	return strings.Join(values, ","), true
}
