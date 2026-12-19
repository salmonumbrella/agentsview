package sync_test

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/testjsonl"
)

func TestClaudeIncrementalEvidenceOnlyTail(t *testing.T) {
	for _, tail := range []string{"not json\n", "{partial"} {
		t.Run(tail, func(t *testing.T) {
			env := setupSingleAgentTestEnv(t, parser.AgentClaude)
			initial := testjsonl.JoinJSONL(testjsonl.ClaudeUserJSON("question", tsZero), testjsonl.ClaudeAssistantJSON("answer", tsZeroS1))
			path := env.writeClaudeSession(t, "proj", "evidence-only.jsonl", initial)
			require.Equal(t, 1, env.engine.SyncAll(t.Context(), nil).Synced)
			before, err := env.db.GetSessionFull(t.Context(), "evidence-only")
			require.NoError(t, err)
			require.NotNil(t, before)
			file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
			require.NoError(t, err)
			_, err = file.WriteString(tail)
			require.NoError(t, err)
			require.NoError(t, file.Close())
			for range 2 {
				env.engine.SyncPaths([]string{path})
				stored, err := env.db.GetSessionFull(t.Context(), "evidence-only")
				require.NoError(t, err)
				require.NotNil(t, stored)
				if tail == "not json\n" {
					require.True(t, stored.LastWriteIncremental)
				}
				require.Equal(t, before.FileSize, stored.FileSize)
				evidence, trusted := db.ExecutionEvidence(*stored)
				require.True(t, trusted)
				if tail == "not json\n" {
					require.Len(t, evidence, 1)
				} else {
					require.Empty(t, evidence)
				}
			}
		})
	}
}
