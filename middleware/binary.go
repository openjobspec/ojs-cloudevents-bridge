package middleware

import (
	"fmt"
	"net/http"
	"net/textproto"
	"strings"
	"time"
	"unicode/utf8"

	cloudevents "github.com/cloudevents/sdk-go/v2/event"
)

// CloudEvents HTTP binary content mode headers (spec § 9.1/§ 9.3, CE-015).
// Context attributes are carried as "ce-"-prefixed headers instead of a
// structured JSON envelope; datacontenttype is additionally recognized via
// the standard HTTP Content-Type header, matching the CloudEvents HTTP
// protocol binding. dataschema is a core ce-* attribute in binary mode.
const (
	binaryHeaderPrefix = "Ce-"

	headerCESpecVersion     = "Ce-Specversion"
	headerCEID              = "Ce-Id"
	headerCEType            = "Ce-Type"
	headerCESource          = "Ce-Source"
	headerCESubject         = "Ce-Subject"
	headerCETime            = "Ce-Time"
	headerCEDataSchema      = "Ce-Dataschema"
	headerCEDataContentType = "Ce-Datacontenttype"
)

// isBinaryCloudEventRequest reports whether header carries the CE-015
// binary content mode discriminator: a non-empty ce-specversion header,
// independent of the request's Content-Type. This mirrors the
// CloudEvents HTTP protocol binding's own encoding-detection rule --
// specversion, not Content-Type, distinguishes binary mode from anything
// else -- so a genuine binary-mode request is recognized, and a plain OJS
// JSON request carrying no ce- headers at all is left completely alone,
// before either has been read.
//
// Only ce-specversion gates detection. A request that sets ce-specversion
// but omits or invalidates another required attribute (ce-id, ce-type,
// ce-source) is still recognized as an attempted binary CloudEvent and is
// rejected with a clear 400 by the shared filter/dedup/conversion pipeline
// (adaptParsedCloudEvent's ce.Validate() call) -- exactly like a
// structured-mode request whose JSON body is missing a required attribute
// -- rather than being silently passed through as if it were an ordinary
// OJS request.
func isBinaryCloudEventRequest(header http.Header) bool {
	return header.Get(headerCESpecVersion) != ""
}

// adaptBinaryCloudEventRequest handles a CloudEvents binary content mode
// request (CE-015): context attributes are read from ce-* headers
// independent of Content-Type, and the request body becomes the CloudEvent
// data attribute verbatim. The constructed event is then run through the
// exact same shared filter/dedup/conversion/rewrite pipeline as the
// structured-mode path (adaptParsedCloudEvent), so a binary-mode request is
// validated, filtered, deduplicated, and converted identically to a
// structured-mode one.
func adaptBinaryCloudEventRequest(w http.ResponseWriter, r *http.Request, cfg *middlewareConfig) (cloudEventAdaptation, *interceptorFailure) {
	body, failure := readBoundedBody(w, r, cfg.maxBodyBytes)
	if failure != nil {
		return cloudEventAdaptation{}, failure
	}

	ce, err := binaryCloudEventFromHeaders(r.Header, body)
	if err != nil {
		return cloudEventAdaptation{}, &interceptorFailure{
			message:    err.Error(),
			statusCode: http.StatusBadRequest,
		}
	}

	return adaptParsedCloudEvent(r, ce, cfg)
}

// binaryCloudEventFromHeaders constructs a CloudEvent from CE-015 binary
// content mode headers and an already-read request body.
//
// Only the exact spec version this bridge speaks (cloudevents.
// CloudEventsVersionV1) is accepted here: cloudevents.Event.SetSpecVersion
// leaves the event's Context nil for any other value, and every other
// EventWriter setter (SetID, SetType, ...) dereferences that Context
// unconditionally and would panic on an unrecognized spec version.
// Rejecting it explicitly, before any setter is called, turns that would-be
// panic into an ordinary 400 response.
//
// Every context and extension attribute header value is canonicalized
// exactly once via decodeBinaryAttributeValue (CEB-048): the CloudEvents
// HTTP Protocol Binding (§ 3.2.3 / § 3.1.3.2) encodes header values by
// RFC 7230 double-quoted-string escaping followed by percent-encoding, so
// this decodes the mirror image and rejects a malformed quoted-string or
// percent sequence with a clean 400. Because id and source are decoded here,
// the CE-012 deduplication key the shared pipeline derives from ce.ID()/
// ce.Source() is always the decoded value, so two encodings of the same
// occurrence cannot bypass deduplication. Required attributes (id, type,
// source) are otherwise set from their (decoded) headers even when
// absent/empty; the shared pipeline's ce.Validate() call rejects a resulting
// invalid event exactly as it already does for structured mode.
func binaryCloudEventFromHeaders(header http.Header, body []byte) (cloudevents.Event, error) {
	specVersion, err := decodeBinaryHeader(header, headerCESpecVersion)
	if err != nil {
		return cloudevents.Event{}, err
	}
	if specVersion != cloudevents.CloudEventsVersionV1 {
		return cloudevents.Event{}, fmt.Errorf(
			"bridge: invalid CloudEvent: unsupported %s %q (only %q is supported)",
			headerCESpecVersion, specVersion, cloudevents.CloudEventsVersionV1,
		)
	}

	id, err := decodeBinaryHeader(header, headerCEID)
	if err != nil {
		return cloudevents.Event{}, err
	}
	ceType, err := decodeBinaryHeader(header, headerCEType)
	if err != nil {
		return cloudevents.Event{}, err
	}
	source, err := decodeBinaryHeader(header, headerCESource)
	if err != nil {
		return cloudevents.Event{}, err
	}

	ce := cloudevents.New(cloudevents.CloudEventsVersionV1)
	ce.SetID(id)
	ce.SetType(ceType)
	ce.SetSource(source)

	subject, err := decodeBinaryHeader(header, headerCESubject)
	if err != nil {
		return cloudevents.Event{}, err
	}
	if subject != "" {
		ce.SetSubject(subject)
	}

	dataSchema, err := decodeBinaryHeader(header, headerCEDataSchema)
	if err != nil {
		return cloudevents.Event{}, err
	}
	if dataSchema != "" {
		ce.SetDataSchema(dataSchema)
	}

	timeValue, err := decodeBinaryHeader(header, headerCETime)
	if err != nil {
		return cloudevents.Event{}, err
	}
	if timeValue != "" {
		parsed, err := time.Parse(time.RFC3339Nano, timeValue)
		if err != nil {
			return cloudevents.Event{}, fmt.Errorf("bridge: invalid CloudEvent: invalid %s header: %w", headerCETime, err)
		}
		ce.SetTime(parsed)
	}

	if values := header.Values(headerCEDataContentType); len(values) > 0 {
		return cloudevents.Event{}, fmt.Errorf(
			"bridge: invalid CloudEvent: %s is forbidden in binary mode; use Content-Type",
			headerCEDataContentType,
		)
	}
	// Content-Type is a native HTTP header carrying datacontenttype verbatim
	// (§ 3.1.1), not a ce-encoded value, so it is used as-is.
	dataContentType := header.Get("Content-Type")
	switch {
	case len(body) > 0:
		_ = ce.SetData(dataContentType, body)
	case dataContentType != "":
		ce.SetDataContentType(dataContentType)
	}

	for name, values := range header {
		extension, ok := binaryExtensionHeaderName(name)
		if !ok || len(values) == 0 {
			continue
		}
		decoded, err := decodeBinaryAttributeValue(values[0])
		if err != nil {
			return cloudevents.Event{}, fmt.Errorf("bridge: invalid CloudEvent: invalid %s extension header: %w", name, err)
		}
		ce.SetExtension(extension, decoded)
	}

	return ce, nil
}

// decodeBinaryHeader reads header name and canonicalizes its value via
// decodeBinaryAttributeValue, wrapping any decode error in a consistent
// bridge 400 message that names the offending header.
func decodeBinaryHeader(header http.Header, name string) (string, error) {
	decoded, err := decodeBinaryAttributeValue(header.Get(name))
	if err != nil {
		return "", fmt.Errorf("bridge: invalid CloudEvent: invalid %s header: %w", name, err)
	}
	return decoded, nil
}

// decodeBinaryAttributeValue decodes one CloudEvents HTTP binary-mode header
// value into its CloudEvent attribute value following the HTTP Protocol
// Binding (§ 3.2.3 / § 3.1.3.2, CEB-048): the value is first unescaped as an
// RFC 7230 § 3.2.6 double-quoted string (when it is one), then a single round
// of percent-decoding is applied. Decoding happens exactly once -- neither
// step is ever re-applied -- so a value can never be double-decoded, and a
// malformed quoted-string or percent sequence (including an overlong or
// otherwise invalid UTF-8 byte sequence) is rejected rather than silently
// mangled.
func decodeBinaryAttributeValue(raw string) (string, error) {
	unquoted, err := unescapeHeaderQuotedString(raw)
	if err != nil {
		return "", err
	}
	return percentDecodeHeaderValue(unquoted)
}

// unescapeHeaderQuotedString unescapes an RFC 7230 § 3.2.6 double-quoted
// string. A value that does not begin with a double quote is returned
// unchanged (the percent-encoded form this binding produces never uses
// quotes, but older senders may). A value that begins with a quote MUST be a
// well-formed quoted-string: terminated by a final unescaped double quote
// with no trailing data, with every backslash escaping exactly one following
// character. Anything else is rejected.
func unescapeHeaderQuotedString(raw string) (string, error) {
	if len(raw) == 0 || raw[0] != '"' {
		return raw, nil
	}
	var b strings.Builder
	b.Grow(len(raw))
	for i := 1; i < len(raw); i++ {
		switch c := raw[i]; c {
		case '\\':
			if i+1 >= len(raw) {
				return "", fmt.Errorf("malformed quoted-string: trailing backslash escape")
			}
			i++
			b.WriteByte(raw[i])
		case '"':
			if i != len(raw)-1 {
				return "", fmt.Errorf("malformed quoted-string: unexpected data after closing quote")
			}
			return b.String(), nil
		default:
			b.WriteByte(c)
		}
	}
	return "", fmt.Errorf("malformed quoted-string: missing closing quote")
}

// percentDecodeHeaderValue performs a single round of percent-decoding. Each
// %XY escape must be two hex digits (either case); unnecessary encoding is
// accepted, but a truncated escape, a non-hex digit, or a decoded byte
// sequence that is not valid UTF-8 (for example the overlong "%C0%A0") is
// rejected, per the HTTP Protocol Binding.
func percentDecodeHeaderValue(s string) (string, error) {
	if !strings.Contains(s, "%") {
		return s, nil
	}
	decoded := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c != '%' {
			decoded = append(decoded, c)
			continue
		}
		if i+2 >= len(s) {
			return "", fmt.Errorf("malformed percent-encoding: truncated escape")
		}
		hi, ok := hexNibble(s[i+1])
		if !ok {
			return "", fmt.Errorf("malformed percent-encoding: invalid hex digit %q", string(s[i+1]))
		}
		lo, ok := hexNibble(s[i+2])
		if !ok {
			return "", fmt.Errorf("malformed percent-encoding: invalid hex digit %q", string(s[i+2]))
		}
		decoded = append(decoded, hi<<4|lo)
		i += 2
	}
	if !utf8.Valid(decoded) {
		return "", fmt.Errorf("malformed percent-encoding: decoded bytes are not valid UTF-8")
	}
	return string(decoded), nil
}

func hexNibble(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	default:
		return 0, false
	}
}

// binaryExtensionHeaderName reports whether name identifies a CloudEvents
// binary-mode extension attribute header: a "ce-"-prefixed header
// (case-insensitive) other than one of the known core context attribute
// headers. It returns the resulting extension attribute name normalized to
// the lowercase-letters-and-digits form the CloudEvents spec requires for
// attribute names (naming-conventions.md): any other character -- for
// example a header word-separator hyphen -- is dropped, rather than
// risking two differently-punctuated headers silently colliding into the
// same extension name.
func binaryExtensionHeaderName(name string) (string, bool) {
	if len(name) <= len(binaryHeaderPrefix) || !strings.EqualFold(name[:len(binaryHeaderPrefix)], binaryHeaderPrefix) {
		return "", false
	}
	switch textproto.CanonicalMIMEHeaderKey(name) {
	case headerCESpecVersion, headerCEID, headerCEType, headerCESource,
		headerCESubject, headerCETime, headerCEDataSchema, headerCEDataContentType:
		return "", false
	}

	lowered := strings.ToLower(name[len(binaryHeaderPrefix):])
	var b strings.Builder
	b.Grow(len(lowered))
	for _, r := range lowered {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		}
	}
	extension := b.String()
	if extension == "" {
		return "", false
	}
	return extension, true
}
