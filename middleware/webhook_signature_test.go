package middleware

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestWebhookSigner_SignVerifyRoundTrip(t *testing.T) {
	signer := NewWebhookSigner([]byte("test-secret"))
	payload := []byte(`{"type":"order.created","args":["abc"]}`)

	sig := signer.Sign(payload)
	if !signer.Verify(payload, sig) {
		t.Error("Verify returned false for a valid signature")
	}
}

func TestWebhookSigner_WrongSecretRejection(t *testing.T) {
	signer1 := NewWebhookSigner([]byte("secret-one"))
	signer2 := NewWebhookSigner([]byte("secret-two"))
	payload := []byte(`{"type":"order.created"}`)

	sig := signer1.Sign(payload)
	if signer2.Verify(payload, sig) {
		t.Error("Verify should reject a signature produced with a different secret")
	}
}

func TestWebhookSigner_MultipleSecretsSignWithPrimaryAndVerifyAny(t *testing.T) {
	primary := NewWebhookSigner([]byte("primary-secret"))
	secondary := NewWebhookSigner([]byte("secondary-secret"))
	rotating := NewWebhookSignerWithSecrets([]byte("primary-secret"), []byte("secondary-secret"))
	payload := []byte(`{"type":"order.created"}`)

	if got, want := rotating.Sign(payload), primary.Sign(payload); got != want {
		t.Errorf("signature = %q, want primary-secret signature %q", got, want)
	}
	if !rotating.Verify(payload, secondary.Sign(payload)) {
		t.Error("rotating signer rejected a valid legacy signature from its secondary secret")
	}
}

func TestWebhookSigner_MultipleSecretsRejectUnknownLegacySignature(t *testing.T) {
	rotating := NewWebhookSignerWithSecrets([]byte("primary-secret"), []byte("secondary-secret"))
	unknown := NewWebhookSigner([]byte("unknown-secret"))
	payload := []byte(`{"type":"order.created"}`)

	if rotating.Verify(payload, unknown.Sign(payload)) {
		t.Error("rotating signer accepted a legacy signature from an unknown secret")
	}
}

func TestWebhookSigner_EmptySecretFailsClosed(t *testing.T) {
	signer := NewWebhookSigner(nil)
	payload := []byte(`{"type":"order.created"}`)
	timestamp := time.Now()

	if got := signer.Sign(payload); got != "" {
		t.Errorf("Sign = %q, want empty failure result", got)
	}
	if signature, ts := signer.SignSpec(payload, timestamp); signature != "" || ts != "" {
		t.Errorf("SignSpec = (%q, %q), want empty failure results", signature, ts)
	}
	if signature, ts := signer.SignWithTimestamp(payload, timestamp); signature != "" || ts != "" {
		t.Errorf("SignWithTimestamp = (%q, %q), want empty failure results", signature, ts)
	}

	emptyKeySignature := hmacSHA256Hex(nil, payload)
	if signer.Verify(payload, emptyKeySignature) {
		t.Error("Verify accepted an empty-key HMAC")
	}

	specTS := strconv.FormatInt(timestamp.Unix(), 10)
	specSignature := SpecSignaturePrefix + hmacSHA256Hex(nil, specSigningPayload(specTS, payload))
	if signer.VerifySpec(payload, specSignature, specTS, DefaultMaxAge) {
		t.Error("VerifySpec accepted an empty-key HMAC")
	}

	legacyTS := timestamp.UTC().Format(time.RFC3339)
	legacySignature := hmacSHA256Hex(nil, timestampedPayload(legacyTS, payload))
	if signer.VerifyWithTimestamp(payload, legacySignature, legacyTS, DefaultMaxAge) {
		t.Error("VerifyWithTimestamp accepted an empty-key HMAC")
	}
}

func TestWebhookSigner_AllEmptySecretsFailClosed(t *testing.T) {
	signer := NewWebhookSignerWithSecrets(nil, []byte{}, nil)
	payload := []byte(`{"type":"order.created"}`)
	timestamp := time.Now()

	if got := signer.Sign(payload); got != "" {
		t.Errorf("Sign = %q, want empty failure result", got)
	}
	if signature, ts := signer.SignSpec(payload, timestamp); signature != "" || ts != "" {
		t.Errorf("SignSpec = (%q, %q), want empty failure results", signature, ts)
	}
	if signature, ts := signer.SignWithTimestamp(payload, timestamp); signature != "" || ts != "" {
		t.Errorf("SignWithTimestamp = (%q, %q), want empty failure results", signature, ts)
	}
	if signer.Verify(payload, hmacSHA256Hex(nil, payload)) {
		t.Error("Verify accepted an empty-key HMAC with an all-empty rotation set")
	}

	specTS := strconv.FormatInt(timestamp.Unix(), 10)
	specSignature := SpecSignaturePrefix + hmacSHA256Hex(nil, specSigningPayload(specTS, payload))
	if signer.VerifySpec(payload, specSignature, specTS, DefaultMaxAge) {
		t.Error("VerifySpec accepted an empty-key HMAC with an all-empty rotation set")
	}
}

func TestWebhookSigner_MixedSecretsIgnoreEmptyEntries(t *testing.T) {
	primary := NewWebhookSigner([]byte("primary-secret"))
	secondary := NewWebhookSigner([]byte("secondary-secret"))
	rotating := NewWebhookSignerWithSecrets(nil, []byte("primary-secret"), []byte{}, []byte("secondary-secret"))
	payload := []byte(`{"type":"order.created"}`)

	if got, want := rotating.Sign(payload), primary.Sign(payload); got != want {
		t.Errorf("signature = %q, want first non-empty secret signature %q", got, want)
	}
	if !rotating.Verify(payload, secondary.Sign(payload)) {
		t.Error("rotating signer rejected a valid signature from a non-empty secondary secret")
	}
	if rotating.Verify(payload, hmacSHA256Hex(nil, payload)) {
		t.Error("rotating signer accepted an empty-key HMAC from an ignored empty entry")
	}

	secondarySpecSignature, ts := secondary.SignSpec(payload, time.Now())
	if !rotating.VerifySpec(payload, secondarySpecSignature, ts, DefaultMaxAge) {
		t.Error("rotating signer rejected a valid spec signature from a non-empty secondary secret")
	}
	emptyKeySpecSignature := SpecSignaturePrefix + hmacSHA256Hex(nil, specSigningPayload(ts, payload))
	if rotating.VerifySpec(payload, emptyKeySpecSignature, ts, DefaultMaxAge) {
		t.Error("rotating signer accepted an empty-key spec HMAC from an ignored empty entry")
	}
}

func hmacSHA256Hex(secret, payload []byte) string {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}

func TestWebhookSigner_TimestampReplayProtection(t *testing.T) {
	signer := NewWebhookSigner([]byte("replay-secret"))
	payload := []byte(`{"type":"test"}`)

	oldTime := time.Now().Add(-10 * time.Minute)
	sig, ts := signer.SignWithTimestamp(payload, oldTime)

	if signer.VerifyWithTimestamp(payload, sig, ts, 5*time.Minute) {
		t.Error("VerifyWithTimestamp should reject a timestamp older than maxAge")
	}
}

func TestWebhookSigner_ValidTimestamp(t *testing.T) {
	signer := NewWebhookSigner([]byte("ts-secret"))
	payload := []byte(`{"type":"test"}`)

	sig, ts := signer.SignWithTimestamp(payload, time.Now())

	if !signer.VerifyWithTimestamp(payload, sig, ts, 5*time.Minute) {
		t.Error("VerifyWithTimestamp should accept a recent timestamp")
	}
}

func TestWebhookSigner_SignWithTimestampExactBytes(t *testing.T) {
	signer := NewWebhookSigner([]byte("fixture-secret"))
	payload := []byte(`{"type":"test"}`)
	timestamp := time.Date(2026, time.August, 3, 4, 0, 0, 0, time.UTC)

	signature, ts := signer.SignWithTimestamp(payload, timestamp)

	if ts != "2026-08-03T04:00:00Z" {
		t.Errorf("timestamp = %q, want 2026-08-03T04:00:00Z", ts)
	}
	const expected = "eae8195ee750b6fe4ebbbbc4e1424ae9d4b9945d30a8b1105333bf6ad44677bf"
	if signature != expected {
		t.Errorf("signature = %q, want %q", signature, expected)
	}
}

// --- OJS spec webhook format (item 5) ---

func TestWebhookSigner_SignSpecExactBytes(t *testing.T) {
	signer := NewWebhookSigner([]byte("fixture-secret"))
	payload := []byte(`{"type":"test"}`)
	timestamp := time.Date(2026, time.August, 3, 4, 0, 0, 0, time.UTC)

	sigHeader, ts := signer.SignSpec(payload, timestamp)

	if ts != "1785729600" {
		t.Errorf("timestamp = %q, want 1785729600", ts)
	}
	const expected = "sha256=f3661f139bf83246dc5cdd088b1dcab4b6aa117f51d1beebbf985196608f661d"
	if sigHeader != expected {
		t.Errorf("signature header = %q, want %q", sigHeader, expected)
	}
}

func TestWebhookSigner_SignVerifySpecRoundTrip(t *testing.T) {
	signer := NewWebhookSigner([]byte("spec-secret"))
	payload := []byte(`{"type":"order.created"}`)

	sigHeader, ts := signer.SignSpec(payload, time.Now())
	if !signer.VerifySpec(payload, sigHeader, ts, DefaultMaxAge) {
		t.Error("VerifySpec returned false for a valid spec signature")
	}
}

func TestWebhookSigner_VerifySpecAcceptsAnySignatureAndSecret(t *testing.T) {
	payload := []byte(`{"type":"order.created"}`)
	timestamp := time.Now()
	firstSigner := NewWebhookSigner([]byte("first-secret"))
	lastSigner := NewWebhookSigner([]byte("last-secret"))
	rotating := NewWebhookSignerWithSecrets([]byte("wrong-first"), []byte("last-secret"))

	firstSignature, ts := firstSigner.SignSpec(payload, timestamp)
	lastSignature, _ := lastSigner.SignSpec(payload, timestamp)
	header := firstSignature + ", " + lastSignature

	if !rotating.VerifySpec(payload, header, ts, DefaultMaxAge) {
		t.Error("VerifySpec rejected a valid late signature × late secret combination")
	}
}

func TestWebhookSigner_VerifySpecAcceptsOldAndNewRotationSignatures(t *testing.T) {
	payload := []byte(`{"type":"order.created"}`)
	timestamp := time.Now()
	newSigner := NewWebhookSigner([]byte("new-secret"))
	oldSigner := NewWebhookSigner([]byte("old-secret"))
	rotating := NewWebhookSignerWithSecrets([]byte("new-secret"), []byte("old-secret"))

	newSignature, ts := newSigner.SignSpec(payload, timestamp)
	oldSignature, _ := oldSigner.SignSpec(payload, timestamp)
	if !rotating.VerifySpec(payload, oldSignature+", "+newSignature, ts, DefaultMaxAge) {
		t.Error("VerifySpec rejected valid old and new rotation signatures")
	}
}

func TestWebhookSigner_VerifySpecRejectsUnboundedOrMalformedCandidates(t *testing.T) {
	signer := NewWebhookSigner([]byte("spec-secret"))
	payload := []byte(`{"type":"order.created"}`)
	signature, ts := signer.SignSpec(payload, time.Now())

	tests := []struct {
		name   string
		header string
	}{
		{name: "empty candidate", header: signature + ",," + signature},
		{name: "oversized candidate", header: SpecSignaturePrefix + strings.Repeat("0", maxSpecSignatureCandidateBytes)},
		{name: "excess candidates", header: strings.Join([]string{signature, signature, signature, signature, signature}, ",")},
		{name: "oversized header", header: strings.Repeat("x", maxSpecSignatureHeaderBytes+1)},
		{name: "malformed candidate", header: signature + ",sha256=not-hex"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if signer.VerifySpec(payload, tt.header, ts, DefaultMaxAge) {
				t.Error("VerifySpec accepted an invalid bounded-signature header")
			}
		})
	}
}

func TestWebhookSigner_VerifySpecRejectsWhenNoCombinationMatches(t *testing.T) {
	payload := []byte(`{"type":"order.created"}`)
	timestamp := time.Now()
	unknownOne := NewWebhookSigner([]byte("unknown-one"))
	unknownTwo := NewWebhookSigner([]byte("unknown-two"))
	rotating := NewWebhookSignerWithSecrets([]byte("active-one"), []byte("active-two"))

	firstSignature, ts := unknownOne.SignSpec(payload, timestamp)
	secondSignature, _ := unknownTwo.SignSpec(payload, timestamp)
	if rotating.VerifySpec(payload, firstSignature+", "+secondSignature, ts, DefaultMaxAge) {
		t.Error("VerifySpec accepted signatures that match no active secret")
	}
}

func TestWebhookSigner_VerifySpecRejectsWithoutActiveSecrets(t *testing.T) {
	payload := []byte(`{"type":"order.created"}`)
	signer := NewWebhookSigner([]byte("known-secret"))
	signature, ts := signer.SignSpec(payload, time.Now())

	if NewWebhookSignerWithSecrets().VerifySpec(payload, signature, ts, DefaultMaxAge) {
		t.Error("VerifySpec accepted a signature without any active secrets")
	}
}

func TestWebhookSigner_VerifySpecRejectsMissingPrefix(t *testing.T) {
	signer := NewWebhookSigner([]byte("spec-secret"))
	payload := []byte(`{"type":"test"}`)

	digest := signer.Sign(payload)
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	if signer.VerifySpec(payload, digest, ts, DefaultMaxAge) {
		t.Error("VerifySpec should reject a signature header without the sha256= prefix")
	}
}

func TestWebhookSigner_VerifySpecRejectsWrongSecret(t *testing.T) {
	signer1 := NewWebhookSigner([]byte("spec-secret-one"))
	signer2 := NewWebhookSigner([]byte("spec-secret-two"))
	payload := []byte(`{"type":"test"}`)

	sigHeader, ts := signer1.SignSpec(payload, time.Now())
	if signer2.VerifySpec(payload, sigHeader, ts, DefaultMaxAge) {
		t.Error("VerifySpec should reject a signature produced with a different secret")
	}
}

func TestWebhookSigner_VerifySpecRejectsStaleTimestamp(t *testing.T) {
	signer := NewWebhookSigner([]byte("spec-secret"))
	payload := []byte(`{"type":"test"}`)

	oldTime := time.Now().Add(-10 * time.Minute)
	sigHeader, ts := signer.SignSpec(payload, oldTime)
	if signer.VerifySpec(payload, sigHeader, ts, DefaultMaxAge) {
		t.Error("VerifySpec should reject a timestamp older than maxAge")
	}
}

func TestWebhookSigner_VerifySpecRejectsFutureTimestamp(t *testing.T) {
	signer := NewWebhookSigner([]byte("spec-secret"))
	payload := []byte(`{"type":"test"}`)

	futureTime := time.Now().Add(DefaultMaxAge + time.Minute)
	sigHeader, ts := signer.SignSpec(payload, futureTime)
	if signer.VerifySpec(payload, sigHeader, ts, DefaultMaxAge) {
		t.Error("VerifySpec should reject a timestamp too far in the future")
	}
}

func TestSpecTimestampIsFresh_SymmetricBoundaries(t *testing.T) {
	now := time.Date(2026, time.August, 3, 4, 10, 0, 0, time.UTC)
	maxAge := 5 * time.Minute
	unixAt := func(t time.Time) string { return strconv.FormatInt(t.Unix(), 10) }

	tests := []struct {
		name      string
		timestamp string
		want      bool
	}{
		{name: "past boundary accepted", timestamp: unixAt(now.Add(-maxAge)), want: true},
		{name: "past outside rejected", timestamp: unixAt(now.Add(-maxAge - time.Second)), want: false},
		{name: "future boundary accepted", timestamp: unixAt(now.Add(maxAge)), want: true},
		{name: "future outside rejected", timestamp: unixAt(now.Add(maxAge + time.Second)), want: false},
		{name: "invalid timestamp rejected", timestamp: "not-a-unix-timestamp", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := specTimestampIsFresh(tt.timestamp, maxAge, now); got != tt.want {
				t.Errorf("specTimestampIsFresh(%q) = %t, want %t", tt.timestamp, got, tt.want)
			}
		})
	}
}

func TestSpecTimestampIsFresh_RejectsNegativeWindow(t *testing.T) {
	now := time.Date(2026, time.August, 3, 4, 10, 0, 0, time.UTC)
	if specTimestampIsFresh(strconv.FormatInt(now.Unix(), 10), -time.Second, now) {
		t.Error("specTimestampIsFresh should reject a negative freshness window")
	}
}

func TestSigningMiddleware_SpecHeaders_ValidSignature(t *testing.T) {
	signer := NewWebhookSigner([]byte("mw-spec-secret"))
	handler := SigningMiddleware(signer)(okHandler())

	payload := []byte(`{"type":"webhook.test"}`)
	sigHeader, ts := signer.SignSpec(payload, time.Now())

	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader(payload))
	req.Header.Set(HeaderSpecSignature, sigHeader)
	req.Header.Set(HeaderTimestamp, ts)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if rec.Body.String() != string(payload) {
		t.Errorf("body = %q, want %q", rec.Body.String(), string(payload))
	}
}

func TestSigningMiddleware_SpecHeaders_RotatedSecretAndMultipleSignatures(t *testing.T) {
	active := NewWebhookSignerWithSecrets([]byte("new-secret"), []byte("old-secret"))
	old := NewWebhookSigner([]byte("old-secret"))
	unknown := NewWebhookSigner([]byte("unknown-secret"))
	handler := SigningMiddleware(active)(okHandler())
	payload := []byte(`{"type":"webhook.test"}`)
	timestamp := time.Now()
	unknownSignature, ts := unknown.SignSpec(payload, timestamp)
	oldSignature, _ := old.SignSpec(payload, timestamp)

	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader(payload))
	req.Header.Set(HeaderSpecSignature, unknownSignature+", "+oldSignature)
	req.Header.Set(HeaderTimestamp, ts)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusOK)
	}
}

func TestSigningMiddleware_SpecHeaders_JoinsRepeatedHeaderFields(t *testing.T) {
	active := NewWebhookSignerWithSecrets([]byte("new-secret"), []byte("old-secret"))
	old := NewWebhookSigner([]byte("old-secret"))
	unknown := NewWebhookSigner([]byte("unknown-secret"))
	handler := SigningMiddleware(active)(okHandler())
	payload := []byte(`{"type":"webhook.test"}`)
	timestamp := time.Now()
	unknownSignature, ts := unknown.SignSpec(payload, timestamp)
	oldSignature, _ := old.SignSpec(payload, timestamp)

	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader(payload))
	req.Header.Add(HeaderSpecSignature, unknownSignature)
	req.Header.Add(HeaderSpecSignature, oldSignature)
	req.Header.Set(HeaderTimestamp, ts)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusOK)
	}
}

func TestSigningMiddleware_SpecHeaders_RejectsExcessRepeatedHeaderFields(t *testing.T) {
	signer := NewWebhookSigner([]byte("mw-spec-secret"))
	payload := []byte(`{"type":"webhook.test"}`)
	signature, ts := signer.SignSpec(payload, time.Now())
	handler := SigningMiddleware(signer)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called for excessive signature candidates")
	}))

	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader(payload))
	for range maxSpecSignatureCandidates + 1 {
		req.Header.Add(HeaderSpecSignature, signature)
	}
	req.Header.Set(HeaderTimestamp, ts)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
}

func TestSigningMiddleware_SpecHeaders_RejectsOversizedRepeatedHeaders(t *testing.T) {
	signer := NewWebhookSigner([]byte("mw-spec-secret"))
	payload := []byte(`{"type":"webhook.test"}`)
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	handler := SigningMiddleware(signer)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called for oversized signature headers")
	}))

	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader(payload))
	req.Body = &failingReadCloser{err: errors.New("body must not be read")}
	for range maxSpecSignatureCandidates {
		req.Header.Add(HeaderSpecSignature, strings.Repeat("x", maxSpecSignatureCandidateBytes))
	}
	req.Header.Set(HeaderTimestamp, ts)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
}

func TestSigningMiddleware_SpecHeaders_InvalidSignature(t *testing.T) {
	signer := NewWebhookSigner([]byte("mw-spec-secret"))
	handler := SigningMiddleware(signer)(okHandler())

	ts := strconv.FormatInt(time.Now().Unix(), 10)

	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader([]byte(`{"type":"webhook.test"}`)))
	req.Header.Set(HeaderSpecSignature, "sha256=deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef")
	req.Header.Set(HeaderTimestamp, ts)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
}

func TestSigningMiddleware_SpecHeaders_ExpiredTimestamp(t *testing.T) {
	signer := NewWebhookSigner([]byte("mw-spec-secret"))
	handler := SigningMiddleware(signer)(okHandler())

	payload := []byte(`{"type":"webhook.test"}`)
	oldTime := time.Now().Add(-10 * time.Minute)
	sigHeader, ts := signer.SignSpec(payload, oldTime)

	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader(payload))
	req.Header.Set(HeaderSpecSignature, sigHeader)
	req.Header.Set(HeaderTimestamp, ts)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
}

func TestSigningMiddleware_SpecHeaders_FutureTimestamp(t *testing.T) {
	signer := NewWebhookSigner([]byte("mw-spec-secret"))
	handler := SigningMiddleware(signer)(okHandler())

	payload := []byte(`{"type":"webhook.test"}`)
	futureTime := time.Now().Add(DefaultMaxAge + time.Minute)
	sigHeader, ts := signer.SignSpec(payload, futureTime)

	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader(payload))
	req.Header.Set(HeaderSpecSignature, sigHeader)
	req.Header.Set(HeaderTimestamp, ts)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
}

func TestSigningMiddleware_PrefersSpecHeadersWhenBothPresent(t *testing.T) {
	signer := NewWebhookSigner([]byte("mw-both-secret"))
	handler := SigningMiddleware(signer)(okHandler())

	payload := []byte(`{"type":"webhook.test"}`)
	specSigHeader, specTS := signer.SignSpec(payload, time.Now())

	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader(payload))
	req.Header.Set(HeaderSpecSignature, specSigHeader)
	req.Header.Set(HeaderTimestamp, specTS)
	// An invalid legacy signature must be ignored because the spec header
	// takes precedence.
	req.Header.Set(HeaderSignature, "deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef")
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusOK)
	}
}

func TestSigningMiddleware_FallsBackToLegacyHeaders(t *testing.T) {
	signer := NewWebhookSigner([]byte("mw-legacy-fallback-secret"))
	handler := SigningMiddleware(signer)(okHandler())

	payload := []byte(`{"type":"webhook.test"}`)
	sig, ts := signer.SignWithTimestamp(payload, time.Now())

	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader(payload))
	req.Header.Set(HeaderSignature, sig)
	req.Header.Set(HeaderTimestamp, ts)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if rec.Body.String() != string(payload) {
		t.Errorf("body = %q, want %q", rec.Body.String(), string(payload))
	}
}

// --- Bounded unauthenticated body reads (item 4) ---

func signingBoundaryPayload() []byte {
	return []byte(`{"type":"webhook.test","padding":"` + strings.Repeat("x", 32) + `"}`)
}

func TestSigningMiddleware_BodyExactlyAtMaxBodyBytesIsAccepted(t *testing.T) {
	signer := NewWebhookSigner([]byte("mw-boundary-secret"))
	payload := signingBoundaryPayload()
	sigHeader, ts := signer.SignSpec(payload, time.Now())

	handler := SigningMiddlewareWithOptions(signer, WithSigningMaxBodyBytes(int64(len(payload))))(okHandler())

	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader(payload))
	req.Header.Set(HeaderSpecSignature, sigHeader)
	req.Header.Set(HeaderTimestamp, ts)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d (a body exactly at the configured limit must be accepted)", rec.Code, http.StatusOK)
	}
	if rec.Body.String() != string(payload) {
		t.Errorf("body = %q, want %q", rec.Body.String(), string(payload))
	}
}

func TestSigningMiddleware_BodyExceedingMaxBodyBytesReturns413(t *testing.T) {
	signer := NewWebhookSigner([]byte("mw-oversize-secret"))
	payload := signingBoundaryPayload()
	// The signature does not need to be valid: an oversized body must be
	// rejected before signature verification is ever attempted.
	ts := strconv.FormatInt(time.Now().Unix(), 10)

	handler := SigningMiddlewareWithOptions(
		signer, WithSigningMaxBodyBytes(int64(len(payload)-1)),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called for an oversized webhook body")
	}))

	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader(payload))
	req.Header.Set(HeaderSpecSignature, "sha256="+strings.Repeat("0", 64))
	req.Header.Set(HeaderTimestamp, ts)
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

func TestSigningMiddleware_ChunkedBodyExactlyAtMaxBodyBytesIsAccepted(t *testing.T) {
	signer := NewWebhookSigner([]byte("mw-chunked-boundary-secret"))
	payload := signingBoundaryPayload()
	sigHeader, ts := signer.SignSpec(payload, time.Now())

	handler := SigningMiddlewareWithOptions(signer, WithSigningMaxBodyBytes(int64(len(payload))))(okHandler())

	req := httptest.NewRequest("POST", "/webhook", newChunkedReader(payload, 3))
	req.Header.Set(HeaderSpecSignature, sigHeader)
	req.Header.Set(HeaderTimestamp, ts)
	// A chunked-transfer body has no Content-Length known ahead of time.
	req.ContentLength = -1
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d (a chunked body exactly at the limit must be accepted)", rec.Code, http.StatusOK)
	}
	if rec.Body.String() != string(payload) {
		t.Errorf("body = %q, want %q", rec.Body.String(), string(payload))
	}
}

func TestSigningMiddleware_ChunkedBodyExceedingMaxBodyBytesReturns413(t *testing.T) {
	signer := NewWebhookSigner([]byte("mw-chunked-oversize-secret"))
	payload := signingBoundaryPayload()
	ts := strconv.FormatInt(time.Now().Unix(), 10)

	handler := SigningMiddlewareWithOptions(
		signer, WithSigningMaxBodyBytes(int64(len(payload)-1)),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("next handler should not be called for an oversized chunked webhook body")
	}))

	req := httptest.NewRequest("POST", "/webhook", newChunkedReader(payload, 3))
	req.Header.Set(HeaderSpecSignature, "sha256="+strings.Repeat("0", 64))
	req.Header.Set(HeaderTimestamp, ts)
	req.ContentLength = -1
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusRequestEntityTooLarge)
	}
}

func TestSigningMiddleware_DefaultMatchesConfigurableVariantWithDefaultOptions(t *testing.T) {
	signer := NewWebhookSigner([]byte("mw-default-parity-secret"))
	payload := signingBoundaryPayload()
	sigHeader, ts := signer.SignSpec(payload, time.Now())

	// SigningMiddleware must behave exactly like
	// SigningMiddlewareWithOptions(signer) with no options, including the
	// same DefaultSigningMaxBodyBytes limit.
	handler := SigningMiddleware(signer)(okHandler())

	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader(payload))
	req.Header.Set(HeaderSpecSignature, sigHeader)
	req.Header.Set(HeaderTimestamp, ts)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if DefaultSigningMaxBodyBytes != 1<<20 {
		t.Errorf("DefaultSigningMaxBodyBytes = %d, want %d (1 MiB)", DefaultSigningMaxBodyBytes, 1<<20)
	}
}

func TestTimestampIsFresh_SymmetricBoundaries(t *testing.T) {
	now := time.Date(2026, time.August, 3, 4, 10, 0, 0, time.UTC)
	maxAge := 5 * time.Minute

	tests := []struct {
		name      string
		timestamp string
		want      bool
	}{
		{name: "past boundary accepted", timestamp: now.Add(-maxAge).Format(time.RFC3339), want: true},
		{name: "past outside rejected", timestamp: now.Add(-maxAge - time.Second).Format(time.RFC3339), want: false},
		{name: "future boundary accepted", timestamp: now.Add(maxAge).Format(time.RFC3339), want: true},
		{name: "future outside rejected", timestamp: now.Add(maxAge + time.Second).Format(time.RFC3339), want: false},
		{name: "offset boundary accepted", timestamp: now.Add(maxAge).In(time.FixedZone("UTC+2", 2*60*60)).Format(time.RFC3339), want: true},
		{name: "invalid timestamp rejected", timestamp: "not-a-timestamp", want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := timestampIsFresh(tt.timestamp, maxAge, now); got != tt.want {
				t.Errorf("timestampIsFresh(%q) = %t, want %t", tt.timestamp, got, tt.want)
			}
		})
	}
}

func TestTimestampIsFresh_RejectsNegativeWindow(t *testing.T) {
	now := time.Date(2026, time.August, 3, 4, 10, 0, 0, time.UTC)
	if timestampIsFresh(now.Format(time.RFC3339), -time.Second, now) {
		t.Error("timestampIsFresh should reject a negative freshness window")
	}
}

func TestWebhookSigner_FutureTimestampRejection(t *testing.T) {
	signer := NewWebhookSigner([]byte("future-secret"))
	payload := []byte(`{"type":"test"}`)

	futureTime := time.Now().Add(DefaultMaxAge + time.Minute)
	sig, ts := signer.SignWithTimestamp(payload, futureTime)

	if signer.VerifyWithTimestamp(payload, sig, ts, DefaultMaxAge) {
		t.Error("VerifyWithTimestamp should reject a timestamp too far in the future")
	}
}

func TestWebhookSigner_ConstantTimeComparison(t *testing.T) {
	signer := NewWebhookSigner([]byte("cmp-secret"))
	payload := []byte(`{"type":"test"}`)

	// Create a fake signature with the same hex length (64 chars for SHA-256).
	fakeSig := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	if signer.Verify(payload, fakeSig) {
		t.Error("Verify should reject a forged signature of the same length")
	}
}

// okHandler is a trivial handler used by middleware tests.
func okHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
		w.Write(body)
	})
}

func TestSigningMiddleware_ValidSignature(t *testing.T) {
	signer := NewWebhookSigner([]byte("mw-secret"))
	handler := SigningMiddleware(signer)(okHandler())

	payload := []byte(`{"type":"webhook.test"}`)
	sig, ts := signer.SignWithTimestamp(payload, time.Now())

	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader(payload))
	req.Header.Set(HeaderSignature, sig)
	req.Header.Set(HeaderTimestamp, ts)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	// Ensure downstream handler received the body.
	if rec.Body.String() != string(payload) {
		t.Errorf("body = %q, want %q", rec.Body.String(), string(payload))
	}
}

func TestSigningMiddleware_MissingSignature(t *testing.T) {
	signer := NewWebhookSigner([]byte("mw-secret"))
	handler := SigningMiddleware(signer)(okHandler())

	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader([]byte(`{}`)))
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
}

func TestSigningMiddleware_InvalidSignature(t *testing.T) {
	signer := NewWebhookSigner([]byte("mw-secret"))
	handler := SigningMiddleware(signer)(okHandler())

	payload := []byte(`{"type":"webhook.test"}`)
	ts := time.Now().UTC().Format(time.RFC3339)

	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader(payload))
	req.Header.Set(HeaderSignature, "deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef")
	req.Header.Set(HeaderTimestamp, ts)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
}

func TestSigningMiddleware_ExpiredTimestamp(t *testing.T) {
	signer := NewWebhookSigner([]byte("mw-secret"))
	handler := SigningMiddleware(signer)(okHandler())

	payload := []byte(`{"type":"webhook.test"}`)
	oldTime := time.Now().Add(-10 * time.Minute)
	sig, ts := signer.SignWithTimestamp(payload, oldTime)

	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader(payload))
	req.Header.Set(HeaderSignature, sig)
	req.Header.Set(HeaderTimestamp, ts)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
}

func TestSigningMiddleware_FutureTimestamp(t *testing.T) {
	signer := NewWebhookSigner([]byte("mw-secret"))
	handler := SigningMiddleware(signer)(okHandler())

	payload := []byte(`{"type":"webhook.test"}`)
	futureTime := time.Now().Add(DefaultMaxAge + time.Minute)
	sig, ts := signer.SignWithTimestamp(payload, futureTime)

	req := httptest.NewRequest("POST", "/webhook", bytes.NewReader(payload))
	req.Header.Set(HeaderSignature, sig)
	req.Header.Set(HeaderTimestamp, ts)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusUnauthorized)
	}
}
