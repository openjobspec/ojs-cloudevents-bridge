// Package middleware provides HTTP middleware for CloudEvents ↔ OJS interoperability.
package middleware

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"strconv"
	"strings"
	"time"
)

const (
	// SpecSignaturePrefix is prepended to the hex-encoded HMAC-SHA256 digest
	// carried by the OJS spec X-OJS-Signature header, e.g. "sha256=<hex>".
	SpecSignaturePrefix = "sha256="

	// Rotation only needs a small overlap window. These bounds prevent an
	// unauthenticated header from causing unbounded split allocations or an
	// excessive candidate × secret comparison matrix.
	maxSpecSignatureCandidates     = 4
	maxSpecSignatureCandidateBytes = 128
	maxSpecSignatureHeaderBytes    = 512
)

// WebhookSigner computes and verifies HMAC-SHA256 signatures for webhook payloads.
//
// It supports two wire formats:
//
//   - The OJS spec format (Sign/VerifySpec): the signature header carries a
//     "sha256=<hex>" prefixed digest, the timestamp is Unix seconds, and the
//     signed bytes are "<timestamp>.<body>".
//   - The legacy format (SignWithTimestamp/VerifyWithTimestamp), retained for
//     backward compatibility: the signature header carries a bare hex digest,
//     the timestamp is RFC 3339, and the signed bytes are "<timestamp><body>"
//     (no separator).
type WebhookSigner struct {
	secrets [][]byte
}

// NewWebhookSigner creates a new WebhookSigner with the given secret.
func NewWebhookSigner(secret []byte) *WebhookSigner {
	return NewWebhookSignerWithSecrets(secret)
}

// NewWebhookSignerWithSecrets creates a signer with multiple active secrets.
// The first secret is used for signing; verification accepts a signature made
// by any active secret, which supports overlap during secret rotation. Empty
// secrets are ignored so a missing configuration value can never enable
// empty-key HMAC. A signer with no non-empty secrets fails closed.
func NewWebhookSignerWithSecrets(secrets ...[]byte) *WebhookSigner {
	cloned := make([][]byte, 0, len(secrets))
	for _, secret := range secrets {
		if len(secret) == 0 {
			continue
		}
		cloned = append(cloned, append([]byte(nil), secret...))
	}
	return &WebhookSigner{secrets: cloned}
}

// Sign computes the HMAC-SHA256 of payload and returns the hex-encoded
// signature. It returns an empty string when no non-empty secret is configured.
func (s *WebhookSigner) Sign(payload []byte) string {
	secret, ok := s.primarySecret()
	if !ok {
		return ""
	}
	mac := hmac.New(sha256.New, secret)
	mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}

// Verify checks that signature is a valid HMAC-SHA256 hex digest of payload
// for any active secret.
func (s *WebhookSigner) Verify(payload []byte, signature string) bool {
	return s.verifyCandidates(payload, []signatureCandidate{decodeSignature(signature)})
}

// SignSpec computes the OJS spec webhook signature for payload at the given
// time: HMAC-SHA256 over "<unix-seconds>.<payload>". It returns the
// "sha256=<hex>" signature header value together with the Unix-seconds
// timestamp string the signature was computed over, both of which are sent
// verbatim as the X-OJS-Signature and X-OJS-Timestamp header values.
func (s *WebhookSigner) SignSpec(payload []byte, timestamp time.Time) (signatureHeader string, ts string) {
	ts = strconv.FormatInt(timestamp.Unix(), 10)
	signature := s.Sign(specSigningPayload(ts, payload))
	if signature == "" {
		return "", ""
	}
	return SpecSignaturePrefix + signature, ts
}

// VerifySpec verifies an OJS spec webhook signature. signatureHeader is the
// raw X-OJS-Signature header, containing one or more comma-separated
// "sha256=<hex>" signatures, and ts is the raw Unix-seconds value of the
// X-OJS-Timestamp header. It rejects timestamps outside the freshness window
// before comparing every supplied signature with every active secret.
func (s *WebhookSigner) VerifySpec(payload []byte, signatureHeader string, ts string, maxAge time.Duration) bool {
	if !specTimestampIsFresh(ts, maxAge, time.Now()) {
		return false
	}
	candidates, ok := parseSpecSignatures(signatureHeader)
	if !ok {
		return false
	}
	return s.verifyCandidates(specSigningPayload(ts, payload), candidates)
}

// SignWithTimestamp creates a signing payload by prepending the RFC 3339 timestamp
// to the raw payload, then returns the hex signature and the timestamp string.
//
// Deprecated: this is the legacy (pre-spec) wire format, retained for
// backward compatibility. New integrations should use SignSpec.
func (s *WebhookSigner) SignWithTimestamp(payload []byte, timestamp time.Time) (signature string, ts string) {
	ts = timestamp.UTC().Format(time.RFC3339)
	signature = s.Sign(timestampedPayload(ts, payload))
	if signature == "" {
		return "", ""
	}
	return signature, ts
}

// VerifyWithTimestamp parses the timestamp string, rejects payloads outside the
// freshness window, reconstructs the signing payload, and verifies the signature.
//
// Deprecated: this is the legacy (pre-spec) wire format, retained for
// backward compatibility. New integrations should use VerifySpec.
func (s *WebhookSigner) VerifyWithTimestamp(payload []byte, signature string, timestamp string, maxAge time.Duration) bool {
	if !timestampIsFresh(timestamp, maxAge, time.Now()) {
		return false
	}
	return s.Verify(timestampedPayload(timestamp, payload), signature)
}

func (s *WebhookSigner) primarySecret() ([]byte, bool) {
	if s == nil || len(s.secrets) == 0 {
		return nil, false
	}
	return s.secrets[0], true
}

type signatureCandidate struct {
	digest [sha256.Size]byte
	valid  int
}

func decodeSignature(value string) signatureCandidate {
	var candidate signatureCandidate
	decoded, err := hex.DecodeString(value)
	if err != nil || len(decoded) != sha256.Size {
		return candidate
	}
	copy(candidate.digest[:], decoded)
	candidate.valid = 1
	return candidate
}

func parseSpecSignatures(header string) ([]signatureCandidate, bool) {
	if len(header) == 0 || len(header) > maxSpecSignatureHeaderBytes {
		return nil, false
	}

	// Count before Split so candidate allocation is bounded by the rotation
	// limit rather than by attacker-controlled comma count.
	candidateCount := strings.Count(header, ",") + 1
	if candidateCount > maxSpecSignatureCandidates {
		return nil, false
	}

	values := strings.Split(header, ",")
	candidates := make([]signatureCandidate, len(values))
	for i, value := range values {
		value = strings.TrimSpace(value)
		if value == "" || len(value) > maxSpecSignatureCandidateBytes {
			return nil, false
		}
		digest, ok := strings.CutPrefix(value, SpecSignaturePrefix)
		if !ok {
			return nil, false
		}
		candidates[i] = decodeSignature(digest)
		if candidates[i].valid != 1 {
			return nil, false
		}
	}
	return candidates, true
}

// verifyCandidates evaluates the complete candidate × secret cross-product.
// Every digest comparison has the same fixed SHA-256 length, and a successful
// comparison never exits early.
func (s *WebhookSigner) verifyCandidates(payload []byte, candidates []signatureCandidate) bool {
	matched := 0
	if s == nil {
		return false
	}
	for _, secret := range s.secrets {
		mac := hmac.New(sha256.New, secret)
		_, _ = mac.Write(payload)
		expected := mac.Sum(nil)
		for _, candidate := range candidates {
			matched |= subtle.ConstantTimeCompare(candidate.digest[:], expected) & candidate.valid
		}
	}
	return matched == 1
}

func timestampedPayload(timestamp string, payload []byte) []byte {
	signingPayload := make([]byte, 0, len(timestamp)+len(payload))
	signingPayload = append(signingPayload, timestamp...)
	return append(signingPayload, payload...)
}

// specSigningPayload builds the OJS spec signing bytes: "<timestamp>.<payload>".
func specSigningPayload(timestamp string, payload []byte) []byte {
	signingPayload := make([]byte, 0, len(timestamp)+1+len(payload))
	signingPayload = append(signingPayload, timestamp...)
	signingPayload = append(signingPayload, '.')
	return append(signingPayload, payload...)
}
