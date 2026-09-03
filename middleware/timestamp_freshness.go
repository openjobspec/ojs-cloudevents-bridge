package middleware

import (
	"strconv"
	"time"
)

// DefaultMaxAge is the default symmetric freshness window for signed webhooks.
const DefaultMaxAge = 5 * time.Minute

// timestampIsFresh reports whether the legacy RFC 3339 X-OJS-Timestamp value
// falls within maxAge of now, applied symmetrically and inclusively in both
// temporal directions (tolerating clock skew as well as replay).
func timestampIsFresh(timestamp string, maxAge time.Duration, now time.Time) bool {
	parsed, err := time.Parse(time.RFC3339, timestamp)
	if err != nil {
		return false
	}
	return ageIsFresh(now.Sub(parsed), maxAge)
}

// specTimestampIsFresh reports whether the OJS spec X-OJS-Timestamp value
// (Unix seconds) falls within maxAge of now, applied with the exact same
// symmetric, inclusive freshness policy as the legacy RFC 3339 format.
func specTimestampIsFresh(timestamp string, maxAge time.Duration, now time.Time) bool {
	seconds, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil {
		return false
	}
	return ageIsFresh(now.Sub(time.Unix(seconds, 0)), maxAge)
}

// ageIsFresh is the shared symmetric, inclusive freshness policy: a negative
// maxAge always rejects, and otherwise an age exactly maxAge in the past or
// future is accepted while anything beyond either boundary is rejected.
func ageIsFresh(age, maxAge time.Duration) bool {
	if maxAge < 0 {
		return false
	}
	return age >= -maxAge && age <= maxAge
}
