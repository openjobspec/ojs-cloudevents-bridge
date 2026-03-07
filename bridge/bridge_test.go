package bridge

import (
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2/event"
	ojs "github.com/openjobspec/ojs-go-sdk"
)

func TestEventToCloudEvent(t *testing.T) {
	now := time.Date(2026, 2, 15, 10, 30, 2, 789000000, time.UTC)
	evt := ojs.Event{
		Type:    "job.completed",
		Source:  "ojs://payments-service/prod",
		Subject: "job_019539a4-b68c-7def-8000-1a2b3c4d5e6f",
		Time:    now,
		Data: map[string]any{
			"job_type":    "email.send",
			"queue":       "email",
			"duration_ms": 1333,
		},
	}

	ce, err := EventToCloudEvent(evt, WithSource("ojs://payments-service/prod"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if got := ce.Type(); got != "org.openjobspec.job.completed" {
		t.Errorf("type = %q, want %q", got, "org.openjobspec.job.completed")
	}
	if got := ce.Source(); got != "ojs://payments-service/prod" {
		t.Errorf("source = %q, want %q", got, "ojs://payments-service/prod")
	}
	if got := ce.Subject(); got != "job_019539a4-b68c-7def-8000-1a2b3c4d5e6f" {
		t.Errorf("subject = %q, want %q", got, "job_019539a4-b68c-7def-8000-1a2b3c4d5e6f")
	}
	if !ce.Time().Equal(now) {
		t.Errorf("time = %v, want %v", ce.Time(), now)
	}
}

func TestJobToCloudEvent(t *testing.T) {
	now := time.Date(2026, 2, 15, 10, 30, 0, 0, time.UTC)
	job := ojs.Job{
		ID:      "job_abc123",
		Type:    "email.send",
		State:   ojs.JobStateCompleted,
		Queue:   "email",
		Attempt: 1,
		Args:    ojs.Args{"to": "user@example.com", "subject": "Hello"},
		CreatedAt: &now,
	}

	ce, err := JobToCloudEvent(job, WithSource("ojs://test"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if got := ce.ID(); got != "job_abc123" {
		t.Errorf("id = %q, want %q", got, "job_abc123")
	}
	if got := ce.Type(); got != "org.openjobspec.job.completed" {
		t.Errorf("type = %q, want %q", got, "org.openjobspec.job.completed")
	}
	if got := ce.Source(); got != "ojs://test" {
		t.Errorf("source = %q, want %q", got, "ojs://test")
	}
	if !ce.Time().Equal(now) {
		t.Errorf("time = %v, want %v", ce.Time(), now)
	}
	if len(ce.Data()) == 0 {
		t.Error("expected non-empty data")
	}
}

func TestCloudEventToJob_PrefixStripping(t *testing.T) {
	ce := cloudevents.New(ceSpecVersion)
	ce.SetID("ce_test123")
	ce.SetType("org.openjobspec.trigger.email.send")
	ce.SetSource("https://api.example.com")
	ce.SetSubject("billing")
	ce.SetTime(time.Date(2026, 2, 15, 14, 22, 0, 0, time.UTC))
	_ = ce.SetData("application/json", map[string]any{
		"to":      "user@example.com",
		"subject": "Hello",
	})

	req, err := CloudEventToJob(ce)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if req.Type != "email.send" {
		t.Errorf("type = %q, want %q", req.Type, "email.send")
	}
	if req.Args["to"] != "user@example.com" {
		t.Errorf("args[to] = %v, want %q", req.Args["to"], "user@example.com")
	}
	if req.Meta["trigger_event_id"] != "ce_test123" {
		t.Errorf("meta.trigger_event_id = %v, want %q", req.Meta["trigger_event_id"], "ce_test123")
	}
	if req.Meta["trigger_source"] != "https://api.example.com" {
		t.Errorf("meta.trigger_source = %v, want %q", req.Meta["trigger_source"], "https://api.example.com")
	}
	if req.Meta["trigger_subject"] != "billing" {
		t.Errorf("meta.trigger_subject = %v, want %q", req.Meta["trigger_subject"], "billing")
	}
}

func TestCloudEventToJob_ExplicitMapping(t *testing.T) {
	ce := cloudevents.New(ceSpecVersion)
	ce.SetID("ce_stripe_123")
	ce.SetType("com.stripe.charge.succeeded")
	ce.SetSource("https://api.stripe.com/v1")
	_ = ce.SetData("application/json", map[string]any{
		"amount":   2000,
		"currency": "usd",
	})

	typeMap := map[string]string{
		"com.stripe.charge.succeeded": "billing.process_charge",
	}

	req, err := CloudEventToJob(ce, WithTypeMap(typeMap))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if req.Type != "billing.process_charge" {
		t.Errorf("type = %q, want %q", req.Type, "billing.process_charge")
	}
	if req.Args["amount"] != float64(2000) {
		t.Errorf("args[amount] = %v, want %v", req.Args["amount"], 2000)
	}
}

func TestCloudEventToJob_UnknownType(t *testing.T) {
	ce := cloudevents.New(ceSpecVersion)
	ce.SetID("ce_unknown")
	ce.SetType("com.unknown.event")
	ce.SetSource("https://example.com")
	_ = ce.SetData("application/json", map[string]any{})

	_, err := CloudEventToJob(ce)
	if err == nil {
		t.Fatal("expected error for unknown CloudEvent type")
	}
}

func TestRoundTrip_EventToCloudEventToJob(t *testing.T) {
	// Create an OJS event, convert to CloudEvent, then convert back to job request.
	now := time.Date(2026, 2, 15, 10, 30, 0, 0, time.UTC)
	evt := ojs.Event{
		Type:    "job.completed",
		Source:  "ojs://test",
		Subject: "job_roundtrip",
		Time:    now,
		Data: map[string]any{
			"job_type": "email.send",
			"queue":    "email",
		},
	}

	ce, err := EventToCloudEvent(evt, WithSource("ojs://test"))
	if err != nil {
		t.Fatalf("EventToCloudEvent: %v", err)
	}

	// The CloudEvent type will be "org.openjobspec.job.completed"
	// We need a type map to convert it back since it's not a trigger type.
	req, err := CloudEventToJob(ce)
	if err != nil {
		t.Fatalf("CloudEventToJob: %v", err)
	}

	// The default prefix stripping maps "org.openjobspec.job.completed" → "job.completed"
	if req.Type != "job.completed" {
		t.Errorf("round-trip type = %q, want %q", req.Type, "job.completed")
	}
	if req.Meta["trigger_source"] != "ojs://test" {
		t.Errorf("round-trip trigger_source = %v, want %q", req.Meta["trigger_source"], "ojs://test")
	}
}

