//go:build pgtest

package postgres_test

import (
	"net"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/postgres"
	"go.kenn.io/agentsview/internal/server"
	"go.kenn.io/agentsview/internal/service"
	"go.kenn.io/agentsview/internal/servicehttp"
)

func TestPGRecallHTTP(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	url := postgres.PGTestURL(t)
	pg, err := postgres.Open(ctx, url, pgE2ESchema, true)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, pg.Close()) })
	require.NoError(t, postgres.EnsureSchema(ctx, pg, pgE2ESchema))

	probe := func(want bool) service.SessionService {
		t.Helper()
		store, err := postgres.NewStore(ctx, url, pgE2ESchema, true)
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, store.Close()) })
		return recallHTTPClient(t, store, want)
	}
	svc := probe(true)
	_, err = svc.ListRecallEntries(ctx, service.RecallFilter{TrustedOnly: true})
	require.NoError(t, err)
	brief, err := svc.QueryRecallEntries(ctx, service.RecallQuery{
		Query: "crates", TrustedOnly: true, Surface: db.RecallQuerySurfaceBrief, IncludeContext: true,
	})
	require.NoError(t, err)
	assert.Empty(t, brief.QueryID)
	assert.Empty(t, brief.ContextEntries)
	_, err = svc.QueryRecallEntries(ctx, service.RecallQuery{Query: "crates", Mode: "hybrid"})
	assert.ErrorIs(t, err, db.ErrSemanticUnavailable)
	_, err = pg.ExecContext(ctx, "DROP TABLE recall_evidence,recall_entries,recall_push_state")
	require.NoError(t, err)
	probe(false)
}

func recallHTTPClient(t *testing.T, store *postgres.Store, want bool) service.SessionService {
	t.Helper()
	ctx := t.Context()
	ts := httptest.NewUnstartedServer(nil)
	port := ts.Listener.Addr().(*net.TCPAddr).Port
	app := server.New(config.Config{Host: "127.0.0.1", Port: port, DataDir: t.TempDir()}, store, nil)
	ts.Config.Handler = app.Handler()
	ts.Start()
	t.Cleanup(ts.Close)
	caps, err := servicehttp.ProbeHTTPServerCapabilities(ctx, ts.URL, "")
	require.NoError(t, err)
	assert.True(t, caps.ReadOnly)
	assert.Equal(t, want, caps.NonRecordingRecall)
	svc := servicehttp.NewHTTPBackendForServer(ts.URL, "", caps)
	assert.Equal(t, want, service.SupportsRecallQueries(svc))
	return svc
}

func TestPGRecallStaleHTTP(t *testing.T) {
	t.Parallel()
	svc := recallHTTPClient(t, postgres.StaleRecallFixture(t), true)
	for _, mode := range []string{"vector", "hybrid"} {
		result, err := svc.QueryRecallEntries(t.Context(), service.RecallQuery{Query: "crates", Mode: mode})
		assert.Nil(t, result)
		require.ErrorIs(t, err, db.ErrSemanticUnavailable)
		assert.ErrorContains(t, err, "west (lag 2 revisions)")
	}
}
