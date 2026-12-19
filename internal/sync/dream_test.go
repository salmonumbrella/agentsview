package sync_test

import (
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/dream"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/testjsonl"
)

func TestDreamResync(t *testing.T) {
	t.Parallel()
	env := setupSingleAgentTestEnv(t, parser.AgentClaude)
	t.Cleanup(env.engine.Close)
	env.writeClaudeSession(t, "sample", "one.jsonl", testjsonl.NewSessionBuilder().
		AddClaudeUser(tsEarly, "Hello").AddClaudeAssistant(tsEarlyS5, "Hi").String())
	require.Equal(t, 1, env.engine.SyncAll(t.Context(), nil).Synced)
	snapshot := dream.Digest{Machine: "local", Date: "2024-01-01", Timezone: "UTC", BuiltAt: time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC),
		Findings: []dream.Finding{{Candidate: dream.Candidate{ID: "session:one", SessionID: "one", Kind: "session", Text: "historical decision"}}}}
	require.NoError(t, env.db.SaveDreamDigest(t.Context(), snapshot))
	stats := env.engine.ResyncAll(t.Context(), nil)
	require.False(t, stats.Aborted, "resync aborted: %v", stats.Warnings)
	require.Equal(t, 1, stats.Synced)
	got, err := env.db.DreamDigest(t.Context(), "local", snapshot.Date)
	require.NoError(t, err)
	assert.Equal(t, snapshot, got)
	require.NoError(t, env.db.DeleteSession(t.Context(), "one"))
	_, err = env.db.DreamDigest(t.Context(), "local", snapshot.Date)
	require.ErrorIs(t, err, sql.ErrNoRows, "a rebuild must preserve source dependencies")
}
