package middleware

import (
	"encoding/json"
	"io"
	"net/http"
	"strconv"
)

func writeJSONError(w http.ResponseWriter, statusCode int, message string) error {
	body, err := json.Marshal(map[string]string{"error": message})
	if err != nil {
		return err
	}

	w.Header().Set("Content-Type", contentTypeJSON)
	w.WriteHeader(statusCode)
	written, err := w.Write(body)
	if err != nil {
		return err
	}
	if written != len(body) {
		return io.ErrShortWrite
	}
	return nil
}

func writeInterceptorFailure(w http.ResponseWriter, failure *interceptorFailure) error {
	if failure.retryAfterSeconds > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(failure.retryAfterSeconds))
	}
	return writeJSONError(w, failure.statusCode, failure.message)
}
