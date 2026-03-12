package bridge

import (
	"fmt"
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

func TestEventToCloudEvent_NilData(t *testing.T) {
	evt := ojs.Event{
		Type:    "job.completed",
		Source:  "ojs://test",
		Subject: "job_nil_data",
		Time:    time.Now().UTC(),
		Data:    nil,
	}

	ce, err := EventToCloudEvent(evt)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := ce.Type(); got != "org.openjobspec.job.completed" {
		t.Errorf("type = %q, want %q", got, "org.openjobspec.job.completed")
	}
	if len(ce.Data()) != 0 {
		t.Errorf("expected empty data for nil input, got %d bytes", len(ce.Data()))
	}
}

func TestEventToCloudEvent_CustomTypePrefix(t *testing.T) {
	evt := ojs.Event{
		Type:    "job.completed",
		Source:  "ojs://test",
		Subject: "job_custom",
		Time:    time.Now().UTC(),
	}

	ce, err := EventToCloudEvent(evt, WithTypePrefix("com.mycompany.ojs."))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := ce.Type(); got != "com.mycompany.ojs.job.completed" {
		t.Errorf("type = %q, want %q", got, "com.mycompany.ojs.job.completed")
	}
}

func TestJobToCloudEvent_NilCreatedAt(t *testing.T) {
	job := ojs.Job{
		ID:        "job_no_time",
		Type:      "report.generate",
		State:     ojs.JobStateActive,
		Queue:     "reports",
		Attempt:   2,
		Args:      ojs.Args{"format": "pdf"},
		CreatedAt: nil,
	}

	ce, err := JobToCloudEvent(job, WithSource("ojs://test"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if ce.Time().IsZero() {
		t.Error("expected non-zero time for nil CreatedAt (should use time.Now)")
	}
	if got := ce.Type(); got != "org.openjobspec.job.active" {
		t.Errorf("type = %q, want %q", got, "org.openjobspec.job.active")
	}
}

func TestJobToCloudEvent_WithMeta(t *testing.T) {
	now := time.Now().UTC()
	job := ojs.Job{
		ID:        "job_with_meta",
		Type:      "billing.charge",
		State:     ojs.JobStateCompleted,
		Queue:     "billing",
		Attempt:   1,
		Args:      ojs.Args{"amount": 2000},
		Meta:      map[string]any{"customer_id": "cust_123"},
		CreatedAt: &now,
	}

	ce, err := JobToCloudEvent(job)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var data map[string]any
	if err := ce.DataAs(&data); err != nil {
		t.Fatalf("failed to parse data: %v", err)
	}
	meta, ok := data["meta"].(map[string]any)
	if !ok {
		t.Fatal("expected meta in CloudEvent data")
	}
	if meta["customer_id"] != "cust_123" {
		t.Errorf("meta.customer_id = %v, want %q", meta["customer_id"], "cust_123")
	}
}

func TestCloudEventToJob_NoData(t *testing.T) {
	ce := cloudevents.New(ceSpecVersion)
	ce.SetID("ce_empty")
	ce.SetType("org.openjobspec.trigger.cleanup.run")
	ce.SetSource("https://cron.example.com")

	req, err := CloudEventToJob(ce)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if req.Type != "cleanup.run" {
		t.Errorf("type = %q, want %q", req.Type, "cleanup.run")
	}
	if req.Args != nil {
		t.Errorf("expected nil args for empty data, got %v", req.Args)
	}
}

func TestCloudEventToJob_WithTime(t *testing.T) {
	ts := time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC)
	ce := cloudevents.New(ceSpecVersion)
	ce.SetID("ce_timed")
	ce.SetType("org.openjobspec.trigger.report.generate")
	ce.SetSource("https://scheduler.example.com")
	ce.SetTime(ts)
	_ = ce.SetData("application/json", map[string]any{"format": "csv"})

	req, err := CloudEventToJob(ce)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if req.Meta["trigger_time"] != "2026-03-10T12:00:00Z" {
		t.Errorf("trigger_time = %v, want %q", req.Meta["trigger_time"], "2026-03-10T12:00:00Z")
	}
}

func TestFilterEvents_Basic(t *testing.T) {
	now := time.Now().UTC()
	events := []ojs.Event{
		{Type: "job.completed", Source: "ojs://test", Subject: "job_1", Time: now},
		{Type: "job.failed", Source: "ojs://test", Subject: "job_2", Time: now},
		{Type: "job.active", Source: "ojs://test", Subject: "job_3", Time: now},
	}

	results, err := FilterEvents(events, WithSource("ojs://test"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(results))
	}
}

func TestFilterEvents_WithFilter(t *testing.T) {
	now := time.Now().UTC()
	events := []ojs.Event{
		{Type: "job.completed", Source: "ojs://test", Subject: "job_1", Time: now},
		{Type: "job.failed", Source: "ojs://test", Subject: "job_2", Time: now},
		{Type: "job.active", Source: "ojs://test", Subject: "job_3", Time: now},
	}

	onlyTerminal := func(eventType string) bool {
		return eventType == "job.completed" || eventType == "job.failed"
	}

	results, err := FilterEvents(events, WithSource("ojs://test"), WithFilter(onlyTerminal))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 filtered results, got %d", len(results))
	}
}

func TestFilterEvents_WithAllowedTypes(t *testing.T) {
	now := time.Now().UTC()
	events := []ojs.Event{
		{Type: "job.completed", Source: "ojs://test", Subject: "job_1", Time: now},
		{Type: "job.failed", Source: "ojs://test", Subject: "job_2", Time: now},
		{Type: "job.active", Source: "ojs://test", Subject: "job_3", Time: now},
		{Type: "job.cancelled", Source: "ojs://test", Subject: "job_4", Time: now},
	}

	results, err := FilterEvents(events, WithAllowedTypes("job.completed"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(results) != 1 {
		t.Fatalf("expected 1 allowed result, got %d", len(results))
	}
	if got := results[0].Type(); got != "org.openjobspec.job.completed" {
		t.Errorf("type = %q, want %q", got, "org.openjobspec.job.completed")
	}
}

func TestFilterEvents_EmptyInput(t *testing.T) {
	results, err := FilterEvents(nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(results) != 0 {
		t.Fatalf("expected 0 results for nil input, got %d", len(results))
	}
}

func TestFilterCloudEvents_Basic(t *testing.T) {
	events := make([]cloudevents.Event, 3)
	for i, typ := range []string{"org.openjobspec.trigger.email.send", "org.openjobspec.trigger.sms.send", "org.openjobspec.trigger.push.send"} {
		ce := cloudevents.New(ceSpecVersion)
		ce.SetID(fmt.Sprintf("ce_%d", i))
		ce.SetType(typ)
		ce.SetSource("https://webhook.example.com")
		_ = ce.SetData("application/json", map[string]any{"recipient": "user"})
		events[i] = ce
	}

	results, err := FilterCloudEvents(events)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(results))
	}
	if results[0].Type != "email.send" {
		t.Errorf("results[0].Type = %q, want %q", results[0].Type, "email.send")
	}
}

func TestFilterCloudEvents_WithAllowedTypes(t *testing.T) {
	events := make([]cloudevents.Event, 3)
	for i, typ := range []string{"org.openjobspec.trigger.email.send", "com.stripe.charge.succeeded", "org.openjobspec.trigger.sms.send"} {
		ce := cloudevents.New(ceSpecVersion)
		ce.SetID(fmt.Sprintf("ce_%d", i))
		ce.SetType(typ)
		ce.SetSource("https://webhook.example.com")
		_ = ce.SetData("application/json", map[string]any{"data": "test"})
		events[i] = ce
	}

	typeMap := map[string]string{
		"com.stripe.charge.succeeded": "billing.process_charge",
	}

	results, err := FilterCloudEvents(events,
		WithAllowedTypes("org.openjobspec.trigger.email.send", "com.stripe.charge.succeeded"),
		WithTypeMap(typeMap),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 allowed results, got %d", len(results))
	}
}

func TestFilterCloudEvents_AllFiltered(t *testing.T) {
	ce := cloudevents.New(ceSpecVersion)
	ce.SetID("ce_1")
	ce.SetType("org.openjobspec.trigger.email.send")
	ce.SetSource("https://example.com")
	_ = ce.SetData("application/json", map[string]any{})

	results, err := FilterCloudEvents([]cloudevents.Event{ce}, WithAllowedTypes("nonexistent.type"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(results) != 0 {
		t.Fatalf("expected 0 results when all filtered out, got %d", len(results))
	}
}

