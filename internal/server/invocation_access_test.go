package server

import (
	"bytes"
	"context"
	"errors"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"go.kenn.io/agentsview/internal/service"
)

func TestInvocationReadClassification(t *testing.T) {
	r, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, invocationModelPath, nil)
	assert.True(t, archiveSessionRead(r))
	assert.False(t, archiveWriteRequest(r))
	assert.True(t, restrictedOperation("reader", http.MethodPost, invocationModelPath))
	assert.False(t, restrictedOperation("reader", http.MethodPost, "/api/v1/sessions/sync"))
}

type invocationFreshness struct{ IngestionFreshness }

func (invocationFreshness) EnsureFresh(context.Context) bool { return false }
func (invocationFreshness) Pending() bool                    { return false }

type invocationServiceFailure struct{ service.SessionService }

func (invocationServiceFailure) InvocationModel(context.Context, service.InvocationModelRequest) (*service.InvocationModelResult, error) {
	return nil, errors.New("private-session private-call private-command private-prompt private-result")
}

func TestInvocationStaleContextAndPrivateFailure(t *testing.T) {
	var logs bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(previous) })
	f := newSyncRouteFixture(t)
	f.srv.ingestionFreshness = invocationFreshness{}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, invocationModelPath, strings.NewReader(`{"agent":"codex","session_id":"private-session","at":"2026-01-01T10:00:01.500Z"}`))
	req.Host = "127.0.0.1:0"
	w := httptest.NewRecorder()
	f.srv.archiveStaleMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, true, r.Context().Value(ctxKeyArchiveStale))
		w.WriteHeader(http.StatusOK)
	})).ServeHTTP(w, req)
	f.srv.sessions = invocationServiceFailure{}
	w = serveJSON(t, f.handler, http.MethodPost, invocationModelPath, map[string]string{"agent": "codex", "session_id": "private-session", "at": "2026-01-01T10:00:01.500Z"})
	assert.Equal(t, http.StatusInternalServerError, w.Code, w.Body.String())
	assert.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	for _, secret := range []string{"private-session", "private-call", "private-command", "private-prompt", "private-result"} {
		assert.NotContains(t, w.Body.String(), secret)
		assert.NotContains(t, logs.String(), secret)
	}
}
