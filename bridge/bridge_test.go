package bridge

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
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

	const eventID = "evt-payment-completed-001"
	ce, err := EventToCloudEvent(
		evt,
		WithSource("ojs://payments-service/prod"),
		WithEventID(eventID),
	)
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
	if got := ce.ID(); got != eventID {
		t.Errorf("id = %q, want authoritative occurrence id %q", got, eventID)
	}
	if err := ce.Validate(); err != nil {
		t.Errorf("expected a valid CloudEvent, got: %v", err)
	}
}

func TestEventToCloudEvent_RequiresAuthoritativeOccurrenceID(t *testing.T) {
	evt := ojs.Event{
		Type:    "job.completed",
		Subject: "job_missing_occurrence_id",
		Time:    time.Date(2026, time.August, 3, 6, 30, 2, 123456789, time.UTC),
	}

	_, err := EventToCloudEvent(evt)
	if err == nil {
		t.Fatal("expected a missing authoritative occurrence ID error")
	}
	if !strings.Contains(err.Error(), "authoritative CloudEvent occurrence id") ||
		!strings.Contains(err.Error(), "WithEventID") {
		t.Errorf("error = %q, want clear WithEventID requirement", err)
	}
}

func TestEventToCloudEvent_RequiresNonEmptyType(t *testing.T) {
	evt := ojs.Event{
		Subject: "job_missing_type",
		Time:    time.Now().UTC(),
	}

	_, err := EventToCloudEvent(evt, WithEventID("evt-missing-type-001"), WithSource("ojs://test"))
	if err == nil {
		t.Fatal("expected a missing event type error")
	}
	if !strings.Contains(err.Error(), "missing event type") {
		t.Errorf("error = %q, want a clear missing-type message", err)
	}
}

func TestEventToCloudEvent_RequiresNonZeroTime(t *testing.T) {
	evt := ojs.Event{
		Type:    "job.completed",
		Subject: "job_missing_time",
	}

	_, err := EventToCloudEvent(evt, WithEventID("evt-missing-time-001"), WithSource("ojs://test"))
	if err == nil {
		t.Fatal("expected a missing authoritative occurrence time error")
	}
	if !strings.Contains(err.Error(), "missing authoritative occurrence time") {
		t.Errorf("error = %q, want a clear missing-time message", err)
	}
}

func TestEventToCloudEvent_WithEventIDUsesValueVerbatim(t *testing.T) {
	evt := ojs.Event{
		Type:    "job.completed",
		Subject: "job_override",
		Time:    time.Now().UTC(),
	}

	const eventID = "upstream/event id:01"
	ce, err := EventToCloudEvent(evt, WithEventID(eventID), WithSource("ojs://test"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := ce.ID(); got != eventID {
		t.Errorf("id = %q, want exact override %q", got, eventID)
	}
}

func TestEventToCloudEvent_WithEmptyEventIDRejectsInvalidEvent(t *testing.T) {
	evt := ojs.Event{
		Type:    "job.completed",
		Subject: "job_invalid_override",
		Time:    time.Now().UTC(),
	}

	ce, err := EventToCloudEvent(evt, WithEventID(""))
	if err == nil {
		t.Fatal("expected error for an empty authoritative CloudEvent id")
	}
	if got := ce.ID(); got != "" {
		t.Errorf("id = %q, want exact empty override", got)
	}
	if !strings.Contains(err.Error(), "must not be empty") {
		t.Errorf("error = %q, want empty occurrence ID context", err)
	}
}

func TestOutboundMappersRejectEventIDsSetIDWouldNormalize(t *testing.T) {
	now := time.Now().UTC()
	event := ojs.Event{
		Type: "job.completed",
		Time: now,
	}
	job := ojs.Job{
		ID:         "job_normalized_id",
		Type:       "email.send",
		State:      ojs.JobStateAvailable,
		Queue:      "email",
		EnqueuedAt: &now,
	}

	for _, eventID := range []string{" leading", "trailing ", "\tboth\t"} {
		t.Run(fmt.Sprintf("%q", eventID), func(t *testing.T) {
			if _, err := EventToCloudEvent(event, WithSource("ojs://test"), WithEventID(eventID)); err == nil {
				t.Error("EventToCloudEvent accepted an ID SetID would normalize")
			} else if !strings.Contains(err.Error(), "preserved exactly") {
				t.Errorf("EventToCloudEvent error = %q, want exact-preservation context", err)
			}

			if _, err := JobToCloudEvent(job, WithSource("ojs://test"), WithEventID(eventID)); err == nil {
				t.Error("JobToCloudEvent accepted an ID SetID would normalize")
			} else if !strings.Contains(err.Error(), "preserved exactly") {
				t.Errorf("JobToCloudEvent error = %q, want exact-preservation context", err)
			}
		})
	}
}

func TestEventToCloudEvent_DuplicateContentPreservesDistinctOccurrenceIDs(t *testing.T) {
	evt := ojs.Event{
		Type:    "job.completed",
		Subject: "job_duplicate_content",
		Time:    time.Now().UTC(),
	}

	first, err := EventToCloudEvent(evt, WithEventID("occurrence-001"), WithSource("ojs://test"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	second, err := EventToCloudEvent(evt, WithEventID("occurrence-002"), WithSource("ojs://test"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if first.ID() != "occurrence-001" || second.ID() != "occurrence-002" {
		t.Errorf("ids = %q and %q, want exact distinct occurrence IDs", first.ID(), second.ID())
	}
}

func TestJobToCloudEvent(t *testing.T) {
	now := time.Date(2026, 2, 15, 10, 30, 0, 0, time.UTC)
	job := ojs.Job{
		ID:         "job_abc123",
		Type:       "email.send",
		State:      ojs.JobStateAvailable,
		Queue:      "email",
		Priority:   7,
		CreatedAt:  &now,
		EnqueuedAt: &now,
	}

	const eventID = "evt-job-enqueued-001"
	ce, err := JobToCloudEvent(job, WithSource("ojs://test"), WithEventID(eventID))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if got := ce.ID(); got != eventID {
		t.Errorf("id = %q, want authoritative occurrence id %q", got, eventID)
	}
	if got := ce.Subject(); got != job.ID {
		t.Errorf("subject = %q, want job ID %q", got, job.ID)
	}
	if got := ce.Type(); got != "org.openjobspec.job.enqueued" {
		t.Errorf("type = %q, want %q", got, "org.openjobspec.job.enqueued")
	}
	if got := ce.Source(); got != "ojs://test" {
		t.Errorf("source = %q, want %q", got, "ojs://test")
	}
	if !ce.Time().Equal(now) {
		t.Errorf("time = %v, want enqueued time %v", ce.Time(), now)
	}
	var data map[string]any
	if err := ce.DataAs(&data); err != nil {
		t.Fatalf("decode data: %v", err)
	}
	if data["job_type"] != job.Type || data["queue"] != job.Queue {
		t.Errorf("data = %#v, want job_type and queue", data)
	}
	if data["priority"] != float64(job.Priority) {
		t.Errorf("priority = %#v, want %d", data["priority"], job.Priority)
	}
	if err := ce.Validate(); err != nil {
		t.Errorf("expected a valid CloudEvent, got: %v", err)
	}
}

func TestJobToCloudEvent_RequiresAuthoritativeOccurrenceID(t *testing.T) {
	now := time.Now().UTC()
	job := ojs.Job{
		ID:         "job_missing_occurrence_id",
		Type:       "email.send",
		State:      ojs.JobStateAvailable,
		Queue:      "email",
		CreatedAt:  &now,
		EnqueuedAt: &now,
	}

	_, err := JobToCloudEvent(job)
	if err == nil {
		t.Fatal("expected a missing authoritative occurrence ID error")
	}
	if !strings.Contains(err.Error(), "authoritative CloudEvent occurrence id") ||
		!strings.Contains(err.Error(), "WithEventID") {
		t.Errorf("error = %q, want clear WithEventID requirement", err)
	}
}

func TestJobToCloudEvent_RequiresExplicitSource(t *testing.T) {
	now := time.Now().UTC()
	job := ojs.Job{
		ID:         "job_missing_source",
		Type:       "email.send",
		State:      ojs.JobStateAvailable,
		Queue:      "email",
		CreatedAt:  &now,
		EnqueuedAt: &now,
	}

	// ojs.Job has no Source field at all, unlike ojs.Event, so JobToCloudEvent
	// always requires an explicit WithSource -- there is no upstream value
	// it could ever fall back to.
	ce, err := JobToCloudEvent(job, WithEventID("evt-job-missing-source-001"))
	if err == nil {
		t.Fatal("expected an error: ojs.Job has no source and no WithSource was supplied")
	}
	if got := ce.Source(); got != "" {
		t.Errorf("source = %q, want empty on error", got)
	}
	if !strings.Contains(err.Error(), "authoritative CloudEvent source") ||
		!strings.Contains(err.Error(), "WithSource") {
		t.Errorf("error = %q, want a clear WithSource requirement", err)
	}
	if strings.Contains(err.Error(), DefaultSource) {
		t.Errorf("error = %q, must not suggest the retired implicit DefaultSource fallback", err)
	}

	ce, err = JobToCloudEvent(job, WithEventID("evt-job-with-source-001"), WithSource("ojs://custom-service/prod"))
	if err != nil {
		t.Fatalf("unexpected error with an explicit source: %v", err)
	}
	if got := ce.Source(); got != "ojs://custom-service/prod" {
		t.Errorf("source = %q, want the explicitly supplied source", got)
	}
}

func TestJobToCloudEvent_RejectsEmptyExplicitSource(t *testing.T) {
	now := time.Now().UTC()
	job := ojs.Job{
		ID:         "job_empty_source",
		Type:       "email.send",
		State:      ojs.JobStateAvailable,
		Queue:      "email",
		CreatedAt:  &now,
		EnqueuedAt: &now,
	}

	_, err := JobToCloudEvent(
		job,
		WithEventID("evt-job-empty-source-001"),
		WithSource(""),
	)
	if err == nil {
		t.Fatal("expected an empty authoritative source error")
	}
	if !strings.Contains(err.Error(), "source must not be empty") {
		t.Errorf("error = %q, want a clear non-empty source requirement", err)
	}
}

func TestJobToCloudEvent_WithEventIDUsesValueVerbatim(t *testing.T) {
	now := time.Now().UTC()
	job := ojs.Job{
		ID:         "job_explicit_event_id",
		Type:       "email.send",
		State:      ojs.JobStateAvailable,
		Queue:      "email",
		CreatedAt:  &now,
		EnqueuedAt: &now,
	}

	const eventID = "worker-7/occurrence:42"
	ce, err := JobToCloudEvent(job, WithEventID(eventID), WithSource("ojs://test"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := ce.ID(); got != eventID {
		t.Errorf("id = %q, want exact override %q", got, eventID)
	}
	if got := ce.Subject(); got != job.ID {
		t.Errorf("subject = %q, want job ID %q", got, job.ID)
	}
}

func TestJobToCloudEvent_WithEmptyEventIDRejectsInvalidEnvelope(t *testing.T) {
	now := time.Now().UTC()
	job := ojs.Job{
		ID:        "job_invalid_event_id",
		Type:      "email.send",
		State:     ojs.JobStateAvailable,
		Queue:     "email",
		CreatedAt: &now,
	}

	ce, err := JobToCloudEvent(job, WithEventID(""))
	if err == nil {
		t.Fatal("expected error for an empty authoritative CloudEvent id")
	}
	if got := ce.ID(); got != "" {
		t.Errorf("id = %q, want exact empty override", got)
	}
	if !strings.Contains(err.Error(), "must not be empty") {
		t.Errorf("error = %q, want empty occurrence ID context", err)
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
	if req.Queue != "" {
		t.Errorf("queue = %q, want empty; CloudEvent subject is trace metadata only", req.Queue)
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
	if got, ok := req.Args["amount"].(json.Number); !ok || got.String() != "2000" {
		t.Errorf("args[amount] = %#v, want json.Number(%q)", req.Args["amount"], "2000")
	}
}

func TestCloudEventToJob_RejectsInvalidCloudEvent(t *testing.T) {
	ce := cloudevents.New(ceSpecVersion)
	ce.SetType("org.openjobspec.trigger.email.send")
	ce.SetSource("https://api.example.com")

	_, err := CloudEventToJob(ce)
	if err == nil {
		t.Fatal("expected validation error for a CloudEvent without id")
	}
}

func TestCloudEventToJob_PreservesLargeJSONInteger(t *testing.T) {
	var ce cloudevents.Event
	if err := json.Unmarshal([]byte(`{
		"specversion":"1.0",
		"id":"ce_large_integer",
		"type":"org.openjobspec.trigger.account.sync",
		"source":"https://api.example.com",
		"datacontenttype":"application/json",
		"data":{"account_id":9007199254740993}
	}`), &ce); err != nil {
		t.Fatalf("unmarshal CloudEvent fixture: %v", err)
	}

	req, err := CloudEventToJob(ce)
	if err != nil {
		t.Fatalf("CloudEventToJob: %v", err)
	}
	accountID, ok := req.Args["account_id"].(json.Number)
	if !ok {
		t.Fatalf("account_id type = %T, want json.Number", req.Args["account_id"])
	}
	if got := accountID.String(); got != "9007199254740993" {
		t.Errorf("account_id = %q, want exact integer", got)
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

func TestCloudEventToJob_RejectsLifecycleFeedbackLoopByDefault(t *testing.T) {
	ce := cloudevents.New(ceSpecVersion)
	ce.SetID("ce_lifecycle_feedback")
	ce.SetType("org.openjobspec.job.completed")
	ce.SetSource("ojs://worker")
	_ = ce.SetData("application/json", map[string]any{"job_type": "email.send"})

	if _, err := CloudEventToJob(ce); err == nil {
		t.Fatal("expected outbound lifecycle event to be rejected as an inbound trigger")
	}
}

func TestCloudEventToJob_ExplicitMappingAllowsLifecycleType(t *testing.T) {
	ce := cloudevents.New(ceSpecVersion)
	ce.SetID("ce_lifecycle_mapped")
	ce.SetType("org.openjobspec.job.completed")
	ce.SetSource("ojs://worker")
	_ = ce.SetData("application/json", map[string]any{"job_type": "email.send"})

	req, err := CloudEventToJob(ce, WithTypeMap(map[string]string{
		"org.openjobspec.job.completed": "analytics.record_completion",
	}))
	if err != nil {
		t.Fatalf("CloudEventToJob: %v", err)
	}
	if req.Type != "analytics.record_completion" {
		t.Errorf("type = %q, want %q", req.Type, "analytics.record_completion")
	}
}

func TestCloudEventToJob_ValidatesResolvedJobTypeAfterMappingAndPrefixStripping(t *testing.T) {
	newEvent := func(eventType string) cloudevents.Event {
		ce := cloudevents.New(ceSpecVersion)
		ce.SetID("ce_validate_resolved_type")
		ce.SetType(eventType)
		ce.SetSource("https://example.com")
		return ce
	}

	for _, tt := range []struct {
		name string
		ce   cloudevents.Event
		opts []Option
		want string
	}{
		{
			name: "empty explicit mapping",
			ce:   newEvent("com.example.mapped"),
			opts: []Option{WithTypeMap(map[string]string{"com.example.mapped": ""})},
			want: "must not be empty",
		},
		{
			name: "uppercase explicit mapping",
			ce:   newEvent("com.example.mapped"),
			opts: []Option{WithTypeMap(map[string]string{"com.example.mapped": "Email.Send"})},
			want: "invalid resolved OJS job type",
		},
		{
			name: "overlong explicit mapping",
			ce:   newEvent("com.example.mapped"),
			opts: []Option{WithTypeMap(map[string]string{"com.example.mapped": strings.Repeat("a", maxOJSJobTypeLength+1)})},
			want: "must not exceed",
		},
		{
			name: "empty prefix suffix",
			ce:   newEvent(TriggerTypePrefix),
			want: "must not be empty",
		},
		{
			name: "malformed prefix suffix",
			ce:   newEvent(TriggerTypePrefix + "email-.send"),
			want: "invalid resolved OJS job type",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := CloudEventToJob(tt.ce, tt.opts...)
			if err == nil {
				t.Fatal("expected resolved job type validation error")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %q, want %q", err, tt.want)
			}
		})
	}
}

func TestCloudEventToJob_AcceptsMaximumLengthValidResolvedJobType(t *testing.T) {
	jobType := strings.Repeat("a", maxOJSJobTypeLength)
	ce := cloudevents.New(ceSpecVersion)
	ce.SetID("ce_max_job_type")
	ce.SetType("com.example.mapped")
	ce.SetSource("https://example.com")

	request, err := CloudEventToJob(ce, WithTypeMap(map[string]string{
		"com.example.mapped": jobType,
	}))
	if err != nil {
		t.Fatalf("CloudEventToJob: %v", err)
	}
	if request.Type != jobType {
		t.Errorf("type length = %d, want accepted %d-byte job type", len(request.Type), maxOJSJobTypeLength)
	}
}

func TestCloudEventToJob_CustomTriggerTypePrefix(t *testing.T) {
	ce := cloudevents.New(ceSpecVersion)
	ce.SetID("ce_custom_trigger")
	ce.SetType("com.acme.trigger.email.send")
	ce.SetSource("https://events.acme.example")
	_ = ce.SetData("application/json", map[string]any{"to": "user@example.com"})

	req, err := CloudEventToJob(ce, WithTriggerTypePrefix("com.acme.trigger."))
	if err != nil {
		t.Fatalf("CloudEventToJob: %v", err)
	}
	if req.Type != "email.send" {
		t.Errorf("type = %q, want %q", req.Type, "email.send")
	}
}

func TestRoundTrip_CustomTriggerNamespaceUsesSeparateInboundOption(t *testing.T) {
	now := time.Date(2026, 2, 15, 10, 30, 0, 0, time.UTC)
	evt := ojs.Event{
		Type:    "email.send",
		Source:  "ojs://test",
		Subject: "trigger_roundtrip",
		Time:    now,
		Data: map[string]any{
			"to": "user@example.com",
		},
	}

	ce, err := EventToCloudEvent(
		evt,
		WithSource("ojs://test"),
		WithTypePrefix("com.acme.trigger."),
		WithEventID("evt-roundtrip-001"),
	)
	if err != nil {
		t.Fatalf("EventToCloudEvent: %v", err)
	}
	if ce.Type() != "com.acme.trigger.email.send" {
		t.Fatalf("CloudEvent type = %q, want %q", ce.Type(), "com.acme.trigger.email.send")
	}

	if _, err := CloudEventToJob(ce, WithTypePrefix("com.acme.trigger.")); err == nil {
		t.Fatal("WithTypePrefix must not configure inbound trigger stripping")
	}

	req, err := CloudEventToJob(ce, WithTriggerTypePrefix("com.acme.trigger."))
	if err != nil {
		t.Fatalf("CloudEventToJob with matching trigger prefix: %v", err)
	}
	if req.Type != evt.Type {
		t.Errorf("round-trip type = %q, want %q", req.Type, evt.Type)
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

	ce, err := EventToCloudEvent(evt, WithEventID("evt-nil-data-001"))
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

	ce, err := EventToCloudEvent(
		evt,
		WithTypePrefix("com.mycompany.ojs."),
		WithEventID("evt-custom-prefix-001"),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := ce.Type(); got != "com.mycompany.ojs.job.completed" {
		t.Errorf("type = %q, want %q", got, "com.mycompany.ojs.job.completed")
	}
}

func TestEventToCloudEvent_OptionsApplyInOrder(t *testing.T) {
	evt := ojs.Event{
		Type:    "job.completed",
		Subject: "job_options",
		Time:    time.Now().UTC(),
	}

	ce, err := EventToCloudEvent(
		evt,
		WithSource("ojs://first"),
		WithSource("ojs://second"),
		WithTypePrefix("com.first."),
		WithTypePrefix("com.second."),
		WithEventID("evt-option-order-001"),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := ce.Source(); got != "ojs://second" {
		t.Errorf("source = %q, want %q", got, "ojs://second")
	}
	if got := ce.Type(); got != "com.second.job.completed" {
		t.Errorf("type = %q, want %q", got, "com.second.job.completed")
	}
}

// --- Outbound source precedence (WithSource vs. evt.Source vs. DefaultSource) ---

func TestEventToCloudEvent_PreservesUpstreamSourceByDefault(t *testing.T) {
	evt := ojs.Event{
		Type:    "job.completed",
		Source:  "ojs://payments-service/prod",
		Subject: "job_source_preserved",
		Time:    time.Now().UTC(),
	}

	ce, err := EventToCloudEvent(evt, WithEventID("evt-source-preserved-001"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := ce.Source(); got != evt.Source {
		t.Errorf("source = %q, want preserved upstream source %q", got, evt.Source)
	}
}

func TestEventToCloudEvent_ExplicitSourceOverridesUpstreamSource(t *testing.T) {
	evt := ojs.Event{
		Type:    "job.completed",
		Source:  "ojs://payments-service/prod",
		Subject: "job_source_overridden",
		Time:    time.Now().UTC(),
	}

	ce, err := EventToCloudEvent(
		evt,
		WithSource("ojs://override/prod"),
		WithEventID("evt-source-override-001"),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := ce.Source(); got != "ojs://override/prod" {
		t.Errorf("source = %q, want explicit override %q", got, "ojs://override/prod")
	}
}

func TestEventToCloudEvent_RequiresSourceWhenUpstreamSourceEmpty(t *testing.T) {
	evt := ojs.Event{
		Type:    "job.completed",
		Subject: "job_source_missing",
		Time:    time.Now().UTC(),
	}

	ce, err := EventToCloudEvent(evt, WithEventID("evt-missing-source-001"))
	if err == nil {
		t.Fatal("expected an error: neither evt.Source nor WithSource supplied a source")
	}
	if got := ce.Source(); got != "" {
		t.Errorf("source = %q, want empty on error", got)
	}
	if !strings.Contains(err.Error(), "authoritative CloudEvent source") ||
		!strings.Contains(err.Error(), "WithSource") {
		t.Errorf("error = %q, want a clear WithSource requirement", err)
	}
	if strings.Contains(err.Error(), DefaultSource) {
		t.Errorf("error = %q, must not suggest the retired implicit DefaultSource fallback", err)
	}
}

func TestEventToCloudEvent_RejectsEmptyExplicitSource(t *testing.T) {
	evt := ojs.Event{
		Type:    "job.completed",
		Source:  "ojs://upstream/prod",
		Subject: "job_source_empty_override",
		Time:    time.Now().UTC(),
	}

	_, err := EventToCloudEvent(
		evt,
		WithEventID("evt-empty-source-001"),
		WithSource(""),
	)
	if err == nil {
		t.Fatal("expected an empty explicit source to override and fail")
	}
	if !strings.Contains(err.Error(), "source must not be empty") {
		t.Errorf("error = %q, want a clear non-empty source requirement", err)
	}
}

func TestEventToCloudEvent_ExplicitSourceSatisfiesRequirementWhenUpstreamEmpty(t *testing.T) {
	evt := ojs.Event{
		Type:    "job.completed",
		Subject: "job_source_supplied",
		Time:    time.Now().UTC(),
	}

	ce, err := EventToCloudEvent(evt, WithEventID("evt-supplied-source-001"), WithSource("ojs://custom-service/prod"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := ce.Source(); got != "ojs://custom-service/prod" {
		t.Errorf("source = %q, want the explicitly supplied source", got)
	}
	if err := ce.Validate(); err != nil {
		t.Errorf("expected a valid CloudEvent, got: %v", err)
	}
}

func TestEventToCloudEvent_LastWithSourceWinsOverUpstreamSource(t *testing.T) {
	evt := ojs.Event{
		Type:    "job.completed",
		Source:  "ojs://upstream/prod",
		Subject: "job_source_order",
		Time:    time.Now().UTC(),
	}

	// A caller-supplied source, even applied before an upstream source would
	// otherwise be preserved, must still win: the last WithSource call sets
	// both the value and the "explicit" flag.
	ce, err := EventToCloudEvent(
		evt,
		WithSource("ojs://explicit/prod"),
		WithEventID("evt-last-source-001"),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := ce.Source(); got != "ojs://explicit/prod" {
		t.Errorf("source = %q, want %q", got, "ojs://explicit/prod")
	}
}

func TestJobToCloudEvent_ScheduledUsesCreatedAtAndScheduledAt(t *testing.T) {
	createdAt := time.Date(2026, 8, 3, 7, 30, 0, 123456789, time.UTC)
	scheduledAt := createdAt.Add(2 * time.Hour)
	job := ojs.Job{
		ID:          "job_scheduled",
		Type:        "report.generate",
		State:       ojs.JobStateScheduled,
		Queue:       "reports",
		CreatedAt:   &createdAt,
		ScheduledAt: &scheduledAt,
	}

	ce, err := JobToCloudEvent(
		job,
		WithSource("ojs://test"),
		WithEventID("evt-job-scheduled-001"),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := ce.Type(); got != "org.openjobspec.job.scheduled" {
		t.Errorf("type = %q, want job.scheduled", got)
	}
	if !ce.Time().Equal(createdAt) {
		t.Errorf("time = %v, want %v", ce.Time(), createdAt)
	}
	var data map[string]any
	if err := ce.DataAs(&data); err != nil {
		t.Fatalf("decode data: %v", err)
	}
	if got := data["scheduled_at"]; got != scheduledAt.Format(time.RFC3339Nano) {
		t.Errorf("scheduled_at = %#v, want %q", got, scheduledAt.Format(time.RFC3339Nano))
	}
}

func TestJobToCloudEvent_CompletedProjectionUsesExactSchemaData(t *testing.T) {
	createdAt := time.Date(2026, 8, 3, 8, 0, 0, 0, time.UTC)
	startedAt := createdAt.Add(250 * time.Millisecond)
	completedAt := startedAt.Add(1500 * time.Millisecond)
	result := map[string]any{"message_id": "msg-123"}
	job := ojs.Job{
		ID:          "job_completed",
		Type:        "email.send",
		State:       ojs.JobStateCompleted,
		Queue:       "email",
		Attempt:     2,
		Meta:        map[string]any{"unrelated": "must-not-leak"},
		Result:      result,
		CreatedAt:   &createdAt,
		StartedAt:   &startedAt,
		CompletedAt: &completedAt,
	}

	ce, err := JobToCloudEvent(
		job,
		WithSource("ojs://test"),
		WithEventID("evt-job-completed-001"),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := ce.Type(); got != "org.openjobspec.job.completed" {
		t.Errorf("type = %q, want job.completed", got)
	}
	if !ce.Time().Equal(completedAt) {
		t.Errorf("time = %v, want completed_at %v", ce.Time(), completedAt)
	}
	var data map[string]any
	if err := ce.DataAs(&data); err != nil {
		t.Fatalf("decode data: %v", err)
	}
	want := map[string]any{
		"job_type":    "email.send",
		"queue":       "email",
		"duration_ms": float64(1500),
		"attempt":     float64(2),
		"result":      result,
	}
	if !reflect.DeepEqual(data, want) {
		t.Errorf("data = %#v, want exact %#v", data, want)
	}
}

func TestJobToCloudEvent_CancelledProjectionOmitsClientWritableMetadata(t *testing.T) {
	createdAt := time.Date(2026, 8, 3, 8, 0, 0, 0, time.UTC)
	cancelledAt := createdAt.Add(5 * time.Minute)
	tests := []struct {
		name string
		meta map[string]any
		want map[string]any
	}{
		{
			name: "reason and actor present",
			meta: map[string]any{
				"reason":       "superseded",
				"cancelled_by": "user:123",
				"unrelated":    "must-not-leak",
			},
			want: map[string]any{
				"job_type": "report.generate",
				"queue":    "reports",
			},
		},
		{
			name: "untrusted metadata has arbitrary types",
			meta: map[string]any{
				"reason":       map[string]any{"spoofed": true},
				"cancelled_by": 42,
			},
			want: map[string]any{
				"job_type": "report.generate",
				"queue":    "reports",
			},
		},
		{
			name: "optional metadata absent",
			meta: map[string]any{"unrelated": "must-not-leak"},
			want: map[string]any{
				"job_type": "report.generate",
				"queue":    "reports",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			job := ojs.Job{
				ID:          "job_cancelled",
				Type:        "report.generate",
				State:       ojs.JobStateCancelled,
				Queue:       "reports",
				Meta:        tt.meta,
				CreatedAt:   &createdAt,
				CancelledAt: &cancelledAt,
			}
			ce, err := JobToCloudEvent(
				job,
				WithSource("ojs://test"),
				WithEventID("evt-job-cancelled-"+tt.name),
			)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got := ce.Type(); got != "org.openjobspec.job.cancelled" {
				t.Errorf("type = %q, want job.cancelled", got)
			}
			if !ce.Time().Equal(cancelledAt) {
				t.Errorf("time = %v, want cancelled_at %v", ce.Time(), cancelledAt)
			}
			var data map[string]any
			if err := ce.DataAs(&data); err != nil {
				t.Fatalf("decode data: %v", err)
			}
			if !reflect.DeepEqual(data, tt.want) {
				t.Errorf("data = %#v, want exact %#v", data, tt.want)
			}
		})
	}
}

func TestJobToCloudEvent_CompletedAndCancelledRequireCompleteFields(t *testing.T) {
	now := time.Date(2026, 8, 3, 8, 0, 0, 0, time.UTC)
	validCompleted := ojs.Job{
		ID:          "job_completed",
		Type:        "email.send",
		State:       ojs.JobStateCompleted,
		Queue:       "email",
		Attempt:     1,
		CreatedAt:   &now,
		StartedAt:   &now,
		CompletedAt: &now,
	}
	validCancelled := ojs.Job{
		ID:          "job_cancelled",
		Type:        "email.send",
		State:       ojs.JobStateCancelled,
		Queue:       "email",
		CreatedAt:   &now,
		CancelledAt: &now,
	}
	tests := []struct {
		name string
		job  ojs.Job
		want string
	}{
		{name: "completed missing id", job: func() ojs.Job { j := validCompleted; j.ID = ""; return j }(), want: "missing job id"},
		{name: "completed missing type", job: func() ojs.Job { j := validCompleted; j.Type = ""; return j }(), want: "missing job type"},
		{name: "completed missing queue", job: func() ojs.Job { j := validCompleted; j.Queue = ""; return j }(), want: "missing queue"},
		{name: "completed missing created at", job: func() ojs.Job { j := validCompleted; j.CreatedAt = nil; return j }(), want: "created_at"},
		{name: "completed missing started at", job: func() ojs.Job { j := validCompleted; j.StartedAt = nil; return j }(), want: "started_at"},
		{name: "completed missing completed at", job: func() ojs.Job { j := validCompleted; j.CompletedAt = nil; return j }(), want: "completed_at"},
		{name: "completed missing attempt", job: func() ojs.Job { j := validCompleted; j.Attempt = 0; return j }(), want: "attempt must be positive"},
		{name: "cancelled missing created at", job: func() ojs.Job { j := validCancelled; j.CreatedAt = nil; return j }(), want: "created_at"},
		{name: "cancelled missing cancelled at", job: func() ojs.Job { j := validCancelled; j.CancelledAt = nil; return j }(), want: "cancelled_at"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := JobToCloudEvent(
				tt.job,
				WithEventID("evt-required-"+tt.name),
				WithSource("ojs://test"),
			)
			if err == nil {
				t.Fatal("expected missing-field error")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %q, want %q", err, tt.want)
			}
		})
	}
}

func TestJobToCloudEvent_ValidatesChronologyBoundaries(t *testing.T) {
	createdAt := time.Date(2026, 8, 3, 7, 30, 0, 123456789, time.UTC)
	finalError := &ojs.JobError{
		Code:    "handler_error",
		Message: "failed",
	}
	tests := []struct {
		name    string
		job     ojs.Job
		wantErr string
	}{
		{
			name: "available occurrence may equal creation",
			job: ojs.Job{
				ID:         "job_available_boundary",
				Type:       "email.send",
				State:      ojs.JobStateAvailable,
				Queue:      "email",
				CreatedAt:  &createdAt,
				EnqueuedAt: &createdAt,
			},
		},
		{
			name: "available occurrence before creation rejected",
			job: ojs.Job{
				ID:         "job_available_invalid",
				Type:       "email.send",
				State:      ojs.JobStateAvailable,
				Queue:      "email",
				CreatedAt:  &createdAt,
				EnqueuedAt: timePointer(createdAt.Add(-time.Nanosecond)),
			},
			wantErr: "enqueued_at timestamp cannot precede created_at",
		},
		{
			name: "available occurrence may equal scheduled time",
			job: ojs.Job{
				ID:          "job_available_scheduled_boundary",
				Type:        "email.send",
				State:       ojs.JobStateAvailable,
				Queue:       "email",
				CreatedAt:   &createdAt,
				EnqueuedAt:  timePointer(createdAt.Add(time.Hour)),
				ScheduledAt: timePointer(createdAt.Add(time.Hour)),
			},
		},
		{
			name: "available occurrence before scheduled time rejected",
			job: ojs.Job{
				ID:          "job_available_scheduled_invalid",
				Type:        "email.send",
				State:       ojs.JobStateAvailable,
				Queue:       "email",
				CreatedAt:   &createdAt,
				EnqueuedAt:  timePointer(createdAt.Add(time.Hour - time.Nanosecond)),
				ScheduledAt: timePointer(createdAt.Add(time.Hour)),
			},
			wantErr: "authoritative enqueue occurrence timestamp cannot precede scheduled_at",
		},
		{
			name: "available scheduled job without later occurrence rejected",
			job: ojs.Job{
				ID:          "job_available_scheduled_unproven",
				Type:        "email.send",
				State:       ojs.JobStateAvailable,
				Queue:       "email",
				CreatedAt:   &createdAt,
				ScheduledAt: timePointer(createdAt.Add(time.Hour)),
			},
			wantErr: "missing authoritative enqueued_at timestamp",
		},
		{
			name: "scheduled time equal to creation rejected",
			job: ojs.Job{
				ID:          "job_scheduled_equal",
				Type:        "email.send",
				State:       ojs.JobStateScheduled,
				Queue:       "email",
				CreatedAt:   &createdAt,
				ScheduledAt: &createdAt,
			},
			wantErr: "scheduled_at timestamp must be after created_at",
		},
		{
			name: "scheduled time after creation accepted",
			job: ojs.Job{
				ID:          "job_scheduled_valid",
				Type:        "email.send",
				State:       ojs.JobStateScheduled,
				Queue:       "email",
				CreatedAt:   &createdAt,
				ScheduledAt: timePointer(createdAt.Add(time.Nanosecond)),
			},
		},
		{
			name: "discard time may equal creation",
			job: ojs.Job{
				ID:          "job_discarded_boundary",
				Type:        "email.send",
				State:       ojs.JobStateDiscarded,
				Queue:       "email",
				Attempt:     1,
				CreatedAt:   &createdAt,
				DiscardedAt: &createdAt,
				Error:       finalError,
			},
		},
		{
			name: "discard time before creation rejected",
			job: ojs.Job{
				ID:          "job_discarded_invalid",
				Type:        "email.send",
				State:       ojs.JobStateDiscarded,
				Queue:       "email",
				Attempt:     1,
				CreatedAt:   &createdAt,
				DiscardedAt: timePointer(createdAt.Add(-time.Nanosecond)),
				Error:       finalError,
			},
			wantErr: "discarded_at timestamp cannot precede created_at",
		},
		{
			name: "completed zero duration accepted",
			job: ojs.Job{
				ID:          "job_completed_boundary",
				Type:        "email.send",
				State:       ojs.JobStateCompleted,
				Queue:       "email",
				Attempt:     1,
				CreatedAt:   &createdAt,
				StartedAt:   &createdAt,
				CompletedAt: &createdAt,
			},
		},
		{
			name: "completed start before creation rejected",
			job: ojs.Job{
				ID:          "job_completed_bad_start",
				Type:        "email.send",
				State:       ojs.JobStateCompleted,
				Queue:       "email",
				Attempt:     1,
				CreatedAt:   &createdAt,
				StartedAt:   timePointer(createdAt.Add(-time.Nanosecond)),
				CompletedAt: &createdAt,
			},
			wantErr: "started_at timestamp cannot precede created_at",
		},
		{
			name: "completed finish before start rejected",
			job: ojs.Job{
				ID:          "job_completed_bad_finish",
				Type:        "email.send",
				State:       ojs.JobStateCompleted,
				Queue:       "email",
				Attempt:     1,
				CreatedAt:   &createdAt,
				StartedAt:   timePointer(createdAt.Add(time.Second)),
				CompletedAt: timePointer(createdAt.Add(time.Second - time.Nanosecond)),
			},
			wantErr: "completed_at timestamp cannot precede started_at",
		},
		{
			name: "cancelled at creation accepted",
			job: ojs.Job{
				ID:          "job_cancelled_boundary",
				Type:        "email.send",
				State:       ojs.JobStateCancelled,
				Queue:       "email",
				CreatedAt:   &createdAt,
				CancelledAt: &createdAt,
			},
		},
		{
			name: "cancelled before creation rejected",
			job: ojs.Job{
				ID:          "job_cancelled_invalid",
				Type:        "email.send",
				State:       ojs.JobStateCancelled,
				Queue:       "email",
				CreatedAt:   &createdAt,
				CancelledAt: timePointer(createdAt.Add(-time.Nanosecond)),
			},
			wantErr: "cancelled_at timestamp cannot precede created_at",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := JobToCloudEvent(tt.job, WithEventID("evt-chronology-"+tt.name), WithSource("ojs://test"))
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatal("expected chronology validation error")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("error = %q, want %q", err, tt.wantErr)
			}
		})
	}
}

func TestJobToCloudEvent_DiscardedRequiresCompleteFinalFailure(t *testing.T) {
	discardedAt := time.Now().UTC()
	job := ojs.Job{
		ID:          "job_discarded",
		Type:        "billing.charge",
		State:       ojs.JobStateDiscarded,
		Queue:       "billing",
		Attempt:     3,
		DiscardedAt: &discardedAt,
		Error: &ojs.JobError{
			Code:    "handler_error",
			Message: "charge declined",
		},
	}

	ce, err := JobToCloudEvent(job, WithEventID("evt-job-discarded-001"), WithSource("ojs://test"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var data map[string]any
	if err := ce.DataAs(&data); err != nil {
		t.Fatalf("failed to parse data: %v", err)
	}
	lastError, ok := data["last_error"].(map[string]any)
	if !ok {
		t.Fatalf("last_error = %#v, want object", data["last_error"])
	}
	if data["total_attempts"] != float64(3) {
		t.Errorf("total_attempts = %#v, want 3", data["total_attempts"])
	}
	if lastError["code"] != "handler_error" || lastError["message"] != "charge declined" {
		t.Errorf("last_error = %#v, want final error fields", lastError)
	}
	if !ce.Time().Equal(discardedAt) {
		t.Errorf("time = %v, want %v", ce.Time(), discardedAt)
	}
}

func timePointer(value time.Time) *time.Time {
	return &value
}

func TestJobToCloudEvent_RejectsUnsupportedLifecycleStates(t *testing.T) {
	now := time.Now().UTC()
	for _, state := range []ojs.JobState{
		ojs.JobStatePending,
		ojs.JobStateActive,
		ojs.JobStateRetryable,
	} {
		t.Run(string(state), func(t *testing.T) {
			job := ojs.Job{
				ID:        "job_unsupported",
				Type:      "email.send",
				State:     state,
				Queue:     "email",
				CreatedAt: &now,
			}
			ce, err := JobToCloudEvent(job, WithEventID("evt-unsupported-"+string(state)), WithSource("ojs://test"))
			if err == nil {
				t.Fatalf("expected unsupported state error, emitted %q", ce.Type())
			}
			if !strings.Contains(err.Error(), `job "job_unsupported"`) ||
				!strings.Contains(err.Error(), `state "`+string(state)+`"`) ||
				!strings.Contains(err.Error(), "unsupported lifecycle state") {
				t.Errorf("error = %q, want job/state context", err)
			}
			if strings.Contains(ce.Type(), "job.active") {
				t.Errorf("must never emit job.active, got %q", ce.Type())
			}
		})
	}
}

func TestJobToCloudEvent_RejectsIncompleteRepresentableStates(t *testing.T) {
	now := time.Now().UTC()
	tests := []struct {
		name string
		job  ojs.Job
		want string
	}{
		{
			name: "available without authoritative enqueue time",
			job:  ojs.Job{ID: "job_available", Type: "email.send", State: ojs.JobStateAvailable, Queue: "email", CreatedAt: &now},
			want: "missing authoritative enqueued_at timestamp",
		},
		{
			name: "scheduled without scheduled at",
			job:  ojs.Job{ID: "job_scheduled", Type: "email.send", State: ojs.JobStateScheduled, Queue: "email", CreatedAt: &now},
			want: "scheduled_at",
		},
		{
			name: "discarded without final error",
			job:  ojs.Job{ID: "job_discarded", Type: "email.send", State: ojs.JobStateDiscarded, Queue: "email", Attempt: 3, DiscardedAt: &now},
			want: "final error",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := JobToCloudEvent(tt.job, WithEventID("evt-incomplete-"+tt.name), WithSource("ojs://test"))
			if err == nil {
				t.Fatal("expected incomplete state error")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error = %q, want %q context", err, tt.want)
			}
		})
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
	ts := time.Date(2026, 3, 10, 12, 0, 0, 123456789, time.UTC)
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
	if req.Meta["trigger_time"] != "2026-03-10T12:00:00.123456789Z" {
		t.Errorf("trigger_time = %v, want %q", req.Meta["trigger_time"], "2026-03-10T12:00:00.123456789Z")
	}
}

func TestFilterEvents_Basic(t *testing.T) {
	now := time.Now().UTC()
	events := []ojs.Event{
		{Type: "job.completed", Source: "ojs://test", Subject: "job_1", Time: now},
		{Type: "job.failed", Source: "ojs://test", Subject: "job_2", Time: now},
		{Type: "job.active", Source: "ojs://test", Subject: "job_3", Time: now},
	}

	results, err := FilterEvents(
		events,
		WithSource("ojs://test"),
		WithEventIDResolver(func(evt ojs.Event) (string, error) {
			return "occurrence-" + evt.Subject, nil
		}),
	)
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

	results, err := FilterEvents(
		events,
		WithSource("ojs://test"),
		WithFilter(onlyTerminal),
		WithEventIDResolver(func(evt ojs.Event) (string, error) {
			return "occurrence-" + evt.Subject, nil
		}),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 filtered results, got %d", len(results))
	}
}

func TestFilterEvents_RejectsFixedEventIDForMultipleConversions(t *testing.T) {
	now := time.Now().UTC()
	events := []ojs.Event{
		{Type: "job.completed", Subject: "job_1", Time: now},
		{Type: "job.failed", Subject: "job_2", Time: now},
	}

	results, err := FilterEvents(events, WithEventID("one-occurrence-only"))
	if err == nil {
		t.Fatal("expected a fixed event ID batch error")
	}
	if results != nil {
		t.Errorf("results = %#v, want nil on preflight rejection", results)
	}
	if !strings.Contains(err.Error(), "single-occurrence") {
		t.Errorf("error = %q, want single-occurrence context", err)
	}
}

func TestFilterEvents_RequiresEventIDResolverForBatch(t *testing.T) {
	now := time.Now().UTC()
	events := []ojs.Event{
		{Type: "job.completed", Subject: "job_1", Time: now},
		{Type: "job.failed", Subject: "job_2", Time: now},
	}

	results, err := FilterEvents(events)
	if err == nil {
		t.Fatal("expected a missing event ID resolver error")
	}
	if results != nil {
		t.Errorf("results = %#v, want nil", results)
	}
	if !strings.Contains(err.Error(), "WithEventIDResolver") {
		t.Errorf("error = %q, want WithEventIDResolver requirement", err)
	}
}

func TestFilterEvents_ResolverProvidesUniqueOrderedBatchIDs(t *testing.T) {
	now := time.Now().UTC()
	events := []ojs.Event{
		{Type: "job.completed", Subject: "same-job", Time: now},
		{Type: "job.completed", Subject: "same-job", Time: now},
		{Type: "job.completed", Subject: "same-job", Time: now},
	}
	var calls int

	results, err := FilterEvents(
		events,
		WithSource("ojs://test"),
		WithEventIDResolver(func(ojs.Event) (string, error) {
			calls++
			return fmt.Sprintf("occurrence-%03d", calls), nil
		}),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("results = %d, want 3", len(results))
	}
	want := []string{"occurrence-001", "occurrence-002", "occurrence-003"}
	for i, ce := range results {
		if ce.ID() != want[i] {
			t.Errorf("results[%d].ID() = %q, want %q", i, ce.ID(), want[i])
		}
	}
}

func TestFilterEvents_ResolverFailurePreservesOrderedPrefixAndError(t *testing.T) {
	now := time.Now().UTC()
	events := []ojs.Event{
		{Type: "job.completed", Subject: "job_1", Time: now},
		{Type: "job.failed", Subject: "job_2", Time: now},
		{Type: "job.active", Subject: "job_3", Time: now},
	}
	resolverErr := errors.New("identity store unavailable")

	results, err := FilterEvents(events, WithSource("ojs://test"), WithEventIDResolver(func(evt ojs.Event) (string, error) {
		if evt.Subject == "job_2" {
			return "", resolverErr
		}
		return "occurrence-" + evt.Subject, nil
	}))
	if !errors.Is(err, resolverErr) {
		t.Fatalf("error = %v, want resolver error %v", err, resolverErr)
	}
	if len(results) != 1 || results[0].Subject() != "job_1" || results[0].ID() != "occurrence-job_1" {
		t.Errorf("results = %#v, want ordered successful prefix for job_1", results)
	}
	if !strings.Contains(err.Error(), "index 1") || !strings.Contains(err.Error(), `"job.failed"`) {
		t.Errorf("error = %q, want original index and type context", err)
	}
}

func TestFilterEvents_OptionsRetainBatchInvocationOrder(t *testing.T) {
	now := time.Now().UTC()
	events := []ojs.Event{
		{Type: "job.completed", Subject: "job_1", Time: now},
		{Type: "job.failed", Subject: "job_2", Time: now},
	}

	var applications []string
	first := Option(func(*config) {
		applications = append(applications, "first")
	})
	second := Option(func(*config) {
		applications = append(applications, "second")
	})

	if _, err := FilterEvents(
		events,
		first,
		second,
		WithSource("ojs://test"),
		WithEventIDResolver(func(evt ojs.Event) (string, error) {
			return "occurrence-" + evt.Subject, nil
		}),
	); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	want := []string{"first", "second", "first", "second", "first", "second"}
	if fmt.Sprint(applications) != fmt.Sprint(want) {
		t.Errorf("option applications = %v, want %v", applications, want)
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

	results, err := FilterEvents(
		events,
		WithAllowedTypes("job.completed"),
		WithEventIDResolver(func(evt ojs.Event) (string, error) {
			return "occurrence-" + evt.Subject, nil
		}),
	)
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

func TestFilterCloudEvents_ValidatesEveryEventBeforeFiltering(t *testing.T) {
	validFiltered := cloudevents.New(ceSpecVersion)
	validFiltered.SetID("ce_valid_filtered")
	validFiltered.SetType("com.example.valid.filtered")
	validFiltered.SetSource("https://example.com")

	invalidFiltered := cloudevents.New(ceSpecVersion)
	invalidFiltered.SetID("ce_invalid_filtered")
	invalidFiltered.SetType("com.example.invalid.filtered")

	validSelected := cloudevents.New(ceSpecVersion)
	validSelected.SetID("ce_valid_selected")
	validSelected.SetType("org.openjobspec.trigger.email.send")
	validSelected.SetSource("https://example.com")

	results, err := FilterCloudEvents(
		[]cloudevents.Event{validFiltered, invalidFiltered, validSelected},
		WithAllowedTypes("org.openjobspec.trigger.email.send"),
	)
	if err == nil {
		t.Fatal("expected the structurally invalid filtered event to fail validation")
	}
	if len(results) != 1 {
		t.Fatalf("result count = %d, want 1 selected valid event", len(results))
	}
	if got := results[0].Type; got != "email.send" {
		t.Errorf("result type = %q, want %q", got, "email.send")
	}

	var conversionError *CloudEventConversionError
	if !errors.As(err, &conversionError) {
		t.Fatalf("error = %T, want *CloudEventConversionError", err)
	}
	if conversionError.Index != 1 {
		t.Errorf("conversion error index = %d, want 1", conversionError.Index)
	}
	if conversionError.Type != "com.example.invalid.filtered" {
		t.Errorf("conversion error type = %q, want %q", conversionError.Type, "com.example.invalid.filtered")
	}
	if !strings.Contains(conversionError.Err.Error(), "invalid CloudEvent") {
		t.Errorf("underlying error = %q, want CloudEvent validation context", conversionError.Err)
	}
	if strings.Contains(err.Error(), "com.example.valid.filtered") {
		t.Errorf("error = %q, valid filtered event must remain silent", err)
	}
}

func TestFilterCloudEvents_ContinuesAfterConversionFailure(t *testing.T) {
	beforeFailure := cloudevents.New(ceSpecVersion)
	beforeFailure.SetID("ce_before_failure")
	beforeFailure.SetType("org.openjobspec.trigger.email.send")
	beforeFailure.SetSource("https://example.com")

	invalid := cloudevents.New(ceSpecVersion)
	invalid.SetID("ce_invalid")
	invalid.SetType("com.example.unknown")
	invalid.SetSource("https://example.com")

	afterFailure := cloudevents.New(ceSpecVersion)
	afterFailure.SetID("ce_after_failure")
	afterFailure.SetType("org.openjobspec.trigger.sms.send")
	afterFailure.SetSource("https://example.com")

	results, err := FilterCloudEvents([]cloudevents.Event{beforeFailure, invalid, afterFailure})
	if err == nil {
		t.Fatal("expected error for unmappable CloudEvent type")
	}
	if len(results) != 2 {
		t.Fatalf("result count = %d, want 2", len(results))
	}
	if got := results[0].Type; got != "email.send" {
		t.Errorf("result type = %q, want %q", got, "email.send")
	}
	if got := results[1].Type; got != "sms.send" {
		t.Errorf("result type = %q, want %q", got, "sms.send")
	}
	if !strings.Contains(err.Error(), `index 1`) ||
		!strings.Contains(err.Error(), `type "com.example.unknown"`) {
		t.Errorf("error = %q, want failing index and type context", err)
	}
}

func TestFilterCloudEvents_AggregatesMultipleFailuresAndPreservesFiltering(t *testing.T) {
	filtered := cloudevents.New(ceSpecVersion)
	filtered.SetID("ce_filtered")
	filtered.SetType("com.example.filtered")
	filtered.SetSource("https://example.com")

	firstInvalid := cloudevents.New(ceSpecVersion)
	firstInvalid.SetID("ce_first_invalid")
	firstInvalid.SetType("com.example.first")
	firstInvalid.SetSource("https://example.com")

	valid := cloudevents.New(ceSpecVersion)
	valid.SetID("ce_valid")
	valid.SetType("org.openjobspec.trigger.email.send")
	valid.SetSource("https://example.com")

	secondInvalid := cloudevents.New(ceSpecVersion)
	secondInvalid.SetID("ce_second_invalid")
	secondInvalid.SetType("org.openjobspec.trigger.sms.send")

	results, err := FilterCloudEvents(
		[]cloudevents.Event{filtered, firstInvalid, valid, secondInvalid},
		WithAllowedTypes(
			"com.example.first",
			"org.openjobspec.trigger.email.send",
			"org.openjobspec.trigger.sms.send",
		),
	)
	if err == nil {
		t.Fatal("expected aggregated conversion error")
	}
	if len(results) != 1 {
		t.Fatalf("result count = %d, want 1", len(results))
	}
	if got := results[0].Type; got != "email.send" {
		t.Errorf("result type = %q, want %q", got, "email.send")
	}
	for _, context := range []string{
		`index 1`,
		`type "com.example.first"`,
		`index 3`,
		`type "org.openjobspec.trigger.sms.send"`,
	} {
		if !strings.Contains(err.Error(), context) {
			t.Errorf("error = %q, want %q", err, context)
		}
	}
	if strings.Contains(err.Error(), "com.example.filtered") {
		t.Errorf("error = %q, filtered event must not be converted", err)
	}
}

func TestFilterCloudEvents_ConversionErrorsAreStructuredAndOrdered(t *testing.T) {
	firstInvalid := cloudevents.New(ceSpecVersion)
	firstInvalid.SetID("ce_first_invalid")
	firstInvalid.SetType("com.example.first")
	firstInvalid.SetSource("https://example.com")

	valid := cloudevents.New(ceSpecVersion)
	valid.SetID("ce_valid")
	valid.SetType("org.openjobspec.trigger.email.send")
	valid.SetSource("https://example.com")

	secondInvalid := cloudevents.New(ceSpecVersion)
	secondInvalid.SetID("ce_second_invalid")
	secondInvalid.SetType("com.example.second")
	secondInvalid.SetSource("https://example.com")

	_, err := FilterCloudEvents([]cloudevents.Event{firstInvalid, valid, secondInvalid})
	if err == nil {
		t.Fatal("expected an aggregated conversion error")
	}

	var joined interface{ Unwrap() []error }
	if !errors.As(err, &joined) {
		t.Fatalf("expected the aggregate error to expose Unwrap() []error, got %T", err)
	}

	var found []*CloudEventConversionError
	for _, sub := range joined.Unwrap() {
		var convErr *CloudEventConversionError
		if errors.As(sub, &convErr) {
			found = append(found, convErr)
		}
	}
	if len(found) != 2 {
		t.Fatalf("expected 2 structured conversion errors, got %d", len(found))
	}
	if found[0].Index != 0 || found[0].Type != "com.example.first" {
		t.Errorf("found[0] = {Index:%d Type:%q}, want {Index:0 Type:%q}", found[0].Index, found[0].Type, "com.example.first")
	}
	if found[1].Index != 2 || found[1].Type != "com.example.second" {
		t.Errorf("found[1] = {Index:%d Type:%q}, want {Index:2 Type:%q}", found[1].Index, found[1].Type, "com.example.second")
	}
	if found[0].Err == nil || found[1].Err == nil {
		t.Error("expected each structured error to carry the underlying conversion error")
	}
}

func TestFilterCloudEvents_InheritsCloudEventValidation(t *testing.T) {
	valid := cloudevents.New(ceSpecVersion)
	valid.SetID("ce_valid")
	valid.SetType("org.openjobspec.trigger.email.send")
	valid.SetSource("https://example.com")

	invalid := cloudevents.New(ceSpecVersion)
	invalid.SetID("ce_missing_source")
	invalid.SetType("org.openjobspec.trigger.sms.send")

	results, err := FilterCloudEvents([]cloudevents.Event{valid, invalid})
	if err == nil {
		t.Fatal("expected validation error for the second CloudEvent")
	}
	if len(results) != 1 {
		t.Fatalf("result count = %d, want 1 converted prefix before validation error", len(results))
	}
}
