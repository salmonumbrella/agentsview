package server

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/service"
)

func TestVersionReportsDocbankConfiguration(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		cfg := config.Config{Host: "127.0.0.1", DataDir: t.TempDir()}
		if enabled {
			cfg.Integrations.Docbank = config.DocbankIntegration{URL: "https://example.com", APIKeyEnv: "DOCBANK_TEST_KEY"}
		}
		d := dbtest.OpenTestDB(t)
		require.NoError(t, d.BackfillImageTextOccurrences(t.Context()))
		s := New(cfg, d, nil)
		rec := httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://127.0.0.1:0/api/v1/version", nil))
		require.Equal(t, http.StatusOK, rec.Code)
		var version VersionInfo
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &version))
		assert.Equal(t, enabled, version.DocbankEnabled)
		assert.Equal(t, enabled, version.FileDigestLookup)
	}
}

type unavailableFileReferences struct{ service.SessionService }

func (unavailableFileReferences) FileReferences(context.Context, string) (service.FileReferencesResult, error) {
	return service.FileReferencesResult{}, service.ErrRevisionBoundReadUnavailable
}

func TestFileReferencesRevisionUnavailable(t *testing.T) {
	s := testServer(t, 30*time.Second)
	s.sessions = unavailableFileReferences{s.sessions}
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "http://127.0.0.1:0/api/v1/sessions/example/file-references", nil))
	assert.Equal(t, http.StatusNotImplemented, rec.Code)
}

func TestFileDigestRoute(t *testing.T) {
	const base = "http://127.0.0.1:0/api/v1/file-references/by-digest/"
	const digest = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	ctx := t.Context()
	cfg := config.Config{Host: "127.0.0.1", DataDir: t.TempDir()}
	d := dbtest.OpenTestDB(t)
	get := func(s *Server, suffix string, status int) string {
		t.Helper()
		rec := httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodGet, base+suffix, nil))
		assertRecorderStatus(t, rec, status)
		return rec.Body.String()
	}
	get(New(cfg, d, nil), digest, http.StatusNotImplemented)
	cfg.ImageText.Enabled = true
	get(New(cfg, struct{ db.Store }{d}, nil), digest, http.StatusNotImplemented)
	s := New(cfg, d, nil)
	get(s, digest, http.StatusNotImplemented)
	for _, suffix := range []string{"short", strings.Repeat("g", 64)} {
		get(s, suffix, http.StatusUnprocessableEntity)
	}

	get(s, digest+"?offset=-1", http.StatusBadRequest)
	get(s, digest+"?limit=-1", http.StatusBadRequest)

	dbtest.SeedSession(t, d, "many", "demo")
	calls := make([]db.ToolCall, 52)
	for i := range calls {
		calls[i] = db.ToolCall{ToolName: "Read", ResultContent: `[{"type":"input_image","image_url":"data:image/png;base64,YWJj"}]`}
	}
	require.NoError(t, d.InsertMessages(ctx, []db.Message{{SessionID: "many", Role: "assistant", ToolCalls: calls}}))
	require.NoError(t, d.BackfillImageTextOccurrences(ctx))
	assert.JSONEq(t, `{"occurrences":[],"total":0}`, get(s, strings.Repeat("0", 64), http.StatusOK))
	var page db.FileDigestResult
	require.NoError(t, json.Unmarshal([]byte(get(s, digest+"?limit=99&offset=1", http.StatusOK)), &page))
	assert.Equal(t, 52, page.Total)
	require.Len(t, page.Occurrences, 50)
	assert.Equal(t, new(1), page.Occurrences[0].CallIndex)
	assert.Equal(t, new(50), page.Occurrences[49].CallIndex)
	d.SetArchiveContent(config.ArchiveContentTranscripts)
	get(s, digest, http.StatusNotImplemented)
}
