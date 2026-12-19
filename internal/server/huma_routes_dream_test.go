package server_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dream"
	"go.kenn.io/agentsview/internal/server"
	"go.kenn.io/agentsview/internal/service"
	"go.kenn.io/agentsview/internal/sync"
)

func TestDreamReadRoutes(t *testing.T) {
	te := setup(t)
	for _, seed := range []struct{ machine, date, id string }{
		{"machine-a", "2026-01-01", "first"},
		{"machine-a", "2026-01-02", "latest"},
		{"machine-b", "2026-01-03", "other-machine"},
	} {
		require.NoError(t, te.db.SaveDreamDigest(t.Context(), dream.Digest{
			Machine: seed.machine, Date: seed.date, Timezone: "UTC", BuiltAt: time.Now(), Model: "fixture",
			Findings: []dream.Finding{{Candidate: dream.Candidate{ID: seed.id}, Decision: "skipped"}},
		}))
	}
	const base = "/api/v1/dream"
	assertStatus(t, te.get(t, base+"/digest"), http.StatusBadRequest)
	assertStatus(t, te.get(t, base+"/digest?machine=machine-a&date=2026-02-31"), http.StatusBadRequest)
	assertStatus(t, te.get(t, base+"/digest?machine=machine-a&date=2026-01-03"), http.StatusNotFound)
	assertStatus(t, te.get(t, base+"/findings?machine=absent"), http.StatusNotFound)

	w := te.get(t, base+"/digest?machine=machine-a")
	assertStatus(t, w, http.StatusOK)
	digest := decode[dream.Digest](t, w)
	require.Equal(t, "machine-a", digest.Machine)
	require.Equal(t, "2026-01-02", digest.Date)

	w = te.get(t, base+"/findings?machine=machine-a&date=2026-01-01")
	assertStatus(t, w, http.StatusOK)
	findings := decode[service.DreamFindings](t, w)
	require.Equal(t, "machine-a", findings.Machine)
	require.Len(t, findings.Findings, 1)
	require.Equal(t, "first", findings.Findings[0].Candidate.ID)
}

func TestDreamRunRouteBuildsCompleteDay(t *testing.T) {
	te := setupWithServerOpts(t, nil, func(cfg *config.Config) {
		cfg.Dream = config.DreamConfig{Enabled: true, Machine: "machine-a", Timezone: "UTC"}
	})
	const request = `{"machine":"machine-a","date":"2026-01-01"}`
	w := te.post(t, "/api/v1/dream/run", request)
	assertStatus(t, w, http.StatusConflict)
	te.engine.RecordStartupReconciled(sync.SyncStats{}, nil)
	w = te.post(t, "/api/v1/dream/run", request)
	assertStatus(t, w, http.StatusOK)
	got := decode[dream.Digest](t, w)
	require.Equal(t, "machine-a", got.Machine)
	require.Equal(t, "2026-01-01", got.Date)
	saved, err := te.db.DreamDigest(t.Context(), "machine-a", "2026-01-01")
	require.NoError(t, err)
	require.Equal(t, got, saved)
	w = te.post(t, "/api/v1/dream/run", `{"machine":"machine-b","date":"2026-01-01"}`)
	assertStatus(t, w, http.StatusBadRequest)
}

func TestDreamRunRouteGuards(t *testing.T) {
	te := setup(t)
	assertStatus(t, te.post(t, "/api/v1/dream/run", `{"date":"2026-01-01"}`), http.StatusBadRequest)
	w := te.post(t, "/api/v1/dream/run", `{"machine":"machine-a","date":"2026-01-01"}`)
	assertStatus(t, w, http.StatusServiceUnavailable)
	require.Contains(t, w.Body.String(), "dream is disabled")

	cfg := config.Config{Host: "127.0.0.1", DataDir: t.TempDir()}
	replica := server.New(cfg, dreamReadOnlyStore{te.db}, nil).Handler()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/v1/dream/run", strings.NewReader(`{"machine":"machine-a"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", "http://127.0.0.1:0")
	req.Host = "127.0.0.1:0"
	req.RemoteAddr = "127.0.0.1:1234"
	w = httptest.NewRecorder()
	replica.ServeHTTP(w, req)
	assertStatus(t, w, http.StatusNotImplemented)
}

type dreamReadOnlyStore struct{ *db.DB }

func (dreamReadOnlyStore) ReadOnly() bool { return true }
