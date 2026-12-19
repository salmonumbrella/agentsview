package sync_test

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/testjsonl"
)

// A half-written tail that later completes loses no record; the archive must hold no gap.
func TestClaudeIncrementalTornTailThenCompleted(t *testing.T) {
	env := setupSingleAgentTestEnv(t, parser.AgentClaude)
	initial := testjsonl.JoinJSONL(testjsonl.ClaudeUserJSON("question", tsZero), testjsonl.ClaudeAssistantJSON("answer", tsZeroS1))
	path := env.writeClaudeSession(t, "proj", "torn.jsonl", initial)
	require.Equal(t, 1, env.engine.SyncAll(t.Context(), nil).Synced)
	next := testjsonl.ClaudeUserJSON("more", "2024-01-01T00:00:02Z")
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	_, err = f.WriteString(next[:len(next)/2])
	require.NoError(t, err)
	require.NoError(t, f.Close())
	env.engine.SyncPaths([]string{path})
	f, err = os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	_, err = f.WriteString(next[len(next)/2:] + "\n")
	require.NoError(t, err)
	require.NoError(t, f.Close())
	env.engine.SyncPaths([]string{path})
	stored, err := env.db.GetSessionFull(t.Context(), "torn")
	require.NoError(t, err)
	require.NotNil(t, stored)
	require.Equal(t, 3, stored.MessageCount)
	evidence, trusted := db.ExecutionEvidence(*stored)
	require.True(t, trusted)
	require.Empty(t, evidence, "no record was lost")
}
