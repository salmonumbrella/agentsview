package server_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestInvocationModelRoute(t *testing.T) {
	te := setup(t)
	for _, tt := range []struct {
		body   string
		status int
	}{
		{`{"agent":"codex","session_id":"private-session","at":"2026-01-01T10:00:01.500Z"}`, http.StatusOK},
		{`{"agent":"codex","session_id":"private-session","at":"private-time"}`, http.StatusBadRequest},
		{`{"agent":123,"session_id":"private-session"}`, http.StatusBadRequest},
		{`{`, http.StatusBadRequest},
		{strings.Repeat("x", 4097), http.StatusRequestEntityTooLarge},
	} {
		w := te.post(t, "/api/v1/invocations/model", tt.body)
		assert.Equal(t, tt.status, w.Code, w.Body.String())
		assert.Equal(t, "no-store", w.Header().Get("Cache-Control"))
		assert.NotContains(t, w.Body.String(), "private-session")
		assert.NotContains(t, w.Body.String(), "private-time")
	}
}
