package bridge

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"strings"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2/event"
)

const maxOJSJobTypeLength = 255

var ojsJobTypePattern = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$`)

// CloudEventToJob converts an incoming CloudEvent to an OJS EnqueueRequest.
// Mapping per spec § 6.1: type is resolved via mapping table or prefix stripping,
// data becomes args, CE metadata is stored in meta for traceability.
func CloudEventToJob(ce cloudevents.Event, opts ...Option) (*EnqueueRequest, error) {
	if err := ce.Validate(); err != nil {
		return nil, fmt.Errorf("bridge: invalid CloudEvent: %w", err)
	}

	cfg := applyOptions(opts...)

	// Resolve job type
	jobType, err := resolveJobType(ce.Type(), cfg)
	if err != nil {
		return nil, err
	}

	// Extract args from data (pass-through mode)
	var args map[string]any
	if len(ce.Data()) > 0 {
		if err := decodeJSONMapUseNumber(ce.Data(), &args); err != nil {
			return nil, fmt.Errorf("bridge: failed to unmarshal CloudEvent data: %w", err)
		}
	}

	// Build traceability metadata per spec § 6.1
	meta := map[string]any{
		"trigger_event_id": ce.ID(),
		"trigger_source":   ce.Source(),
	}
	if ce.Subject() != "" {
		meta["trigger_subject"] = ce.Subject()
	}
	if !ce.Time().IsZero() {
		meta["trigger_time"] = ce.Time().Format(time.RFC3339Nano)
	}

	req := &EnqueueRequest{
		Type: jobType,
		Args: args,
		Meta: meta,
	}
	return req, nil
}

func decodeJSONMapUseNumber(data []byte, destination *map[string]any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode(destination); err != nil {
		return err
	}

	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return fmt.Errorf("multiple JSON values")
		}
		return err
	}
	return nil
}

// resolveJobType determines the OJS job type from a CloudEvent type.
// Explicit mapping table takes precedence over prefix stripping (spec § 6.2).
func resolveJobType(ceType string, cfg config) (string, error) {
	if cfg.typeMap != nil {
		if jt, ok := cfg.typeMap[ceType]; ok {
			return validateResolvedJobType(jt)
		}
	}

	// Only the configured inbound trigger namespace may be stripped
	// implicitly. Outbound lifecycle prefixes are intentionally not accepted
	// here, preventing emitted job events from feeding back into enqueue.
	if cfg.triggerTypePrefix != "" && strings.HasPrefix(ceType, cfg.triggerTypePrefix) {
		return validateResolvedJobType(ceType[len(cfg.triggerTypePrefix):])
	}

	return "", fmt.Errorf("bridge: cannot resolve OJS job type from CloudEvent type %q (no mapping and no recognized trigger prefix)", ceType)
}

func validateResolvedJobType(jobType string) (string, error) {
	if jobType == "" {
		return "", fmt.Errorf("bridge: resolved OJS job type must not be empty")
	}
	if len(jobType) > maxOJSJobTypeLength {
		return "", fmt.Errorf(
			"bridge: resolved OJS job type must not exceed %d characters, got %d",
			maxOJSJobTypeLength,
			len(jobType),
		)
	}
	if !ojsJobTypePattern.MatchString(jobType) {
		return "", fmt.Errorf(
			"bridge: invalid resolved OJS job type %q: must match pattern ^[a-z][a-z0-9_]*(\\.[a-z][a-z0-9_]*)*$",
			jobType,
		)
	}
	return jobType, nil
}
