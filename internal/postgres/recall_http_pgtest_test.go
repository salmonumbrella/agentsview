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
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/postgres"
	"go.kenn.io/agentsview/internal/server"
	"go.kenn.io/agentsview/internal/service"
	"go.kenn.io/agentsview/internal/servicehttp"
	"go.kenn.io/agentsview/internal/storage"
)

func TestPGRecallHTTP(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	url := postgres.PGTestURL(t)
	local := dbtest.OpenTestDB(t)
	dbtest.SeedSession(t, local, "source", "orchard")
	_, err := local.InsertRecallEntry(ctx, db.RecallEntry{
		ID: "apple", SourceSessionID: "source", Project: "orchard", Type: "procedure", Scope: "project",
		Title: "Check inventory", Body: "Count apples before shipping.", Transferable: true, ProvenanceOK: true,
		Evidence: []db.RecallEvidence{{SessionID: "source", Snippet: "Inspect crates"}},
	})
	require.NoError(t, err)
	_, err = local.ReviewRecallEntry(ctx, "apple", db.RecallReviewApprove)
	require.NoError(t, err)
	s, err := postgres.New(ctx, url, pgE2ESchema, local, "station", true, storage.PusherOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, s.Close()) })
	_, err = s.Push(ctx, false, nil)
	require.NoError(t, err)

	probe := func(want bool) service.SessionService {
		t.Helper()
		store, err := postgres.NewStore(ctx, url, pgE2ESchema, true)
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, store.Close()) })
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
	svc := probe(true)
	list, err := svc.ListRecallEntries(ctx, service.RecallFilter{TrustedOnly: true})
	require.NoError(t, err)
	require.Len(t, list.RecallEntries, 1)
	assert.Equal(t, "apple", list.RecallEntries[0].ID)
	entry, err := svc.GetRecallEntry(ctx, "apple")
	require.NoError(t, err)
	require.NotNil(t, entry)
	assert.Equal(t, "human_reviewed", entry.ReviewState)
	brief, err := svc.QueryRecallEntries(ctx, service.RecallQuery{
		Query: "crates", TrustedOnly: true, Surface: db.RecallQuerySurfaceBrief, IncludeContext: true,
	})
	require.NoError(t, err)
	assert.Empty(t, brief.QueryID)
	assert.Contains(t, brief.Context, "Count apples")
	require.Len(t, brief.ContextEntries, 1)
	require.Len(t, brief.ContextEntries[0].Evidence, 1)
	assert.Equal(t, "Inspect crates", brief.ContextEntries[0].Evidence[0].Snippet)
	_, err = svc.QueryRecallEntries(ctx, service.RecallQuery{Query: "crates", Mode: "hybrid"})
	assert.ErrorIs(t, err, db.ErrSemanticUnavailable)
	_, err = s.DB().ExecContext(ctx, "DROP TABLE recall_evidence,recall_entries,recall_push_state")
	require.NoError(t, err)
	probe(false)
}
