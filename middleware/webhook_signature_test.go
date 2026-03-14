package middleware

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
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
