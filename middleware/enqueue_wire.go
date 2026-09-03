package middleware

import "github.com/openjobspec/ojs-cloudevents-bridge/bridge"

// ojsHTTPEnqueueRequest is the OJS HTTP enqueue wire shape. The public
// bridge.EnqueueRequest remains map-valued for convenience, while HTTP args
// are always emitted as the mandatory positional array required by OJS.
type ojsHTTPEnqueueRequest struct {
	Type  string         `json:"type"`
	Args  []any          `json:"args"`
	Queue string         `json:"queue,omitempty"`
	Meta  map[string]any `json:"meta,omitempty"`
}

func toOJSHTTPEnqueueRequest(req *bridge.EnqueueRequest) ojsHTTPEnqueueRequest {
	args := make([]any, 0, 1)
	if req.Args != nil {
		args = append(args, req.Args)
	}

	return ojsHTTPEnqueueRequest{
		Type:  req.Type,
		Args:  args,
		Queue: req.Queue,
		Meta:  req.Meta,
	}
}
