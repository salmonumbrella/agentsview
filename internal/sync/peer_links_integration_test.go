package sync_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/peerlink"
	"go.kenn.io/agentsview/internal/sync"
	"go.kenn.io/agentsview/internal/testjsonl"
)

func TestSentAndReceivedPeerMessageLinkBothWays(t *testing.T) {
	t.Parallel()
	const receiverID = "0198c0de-0000-7000-8000-000000004769"
	root := t.TempDir()
	claudeRoot, codexRoot := filepath.Join(root, "claude"), filepath.Join(root, "codex")
	require.NoError(t, os.MkdirAll(filepath.Join(claudeRoot, "project"), 0o700))
	require.NoError(t, os.MkdirAll(codexRoot, 0o700))
	sender := testjsonl.JoinJSONL(
		testjsonl.ClaudeUserJSON("Ask the reviewer to count", "2026-10-01T10:00:00Z"),
		testjsonl.ClaudeAssistantJSON([]map[string]any{{
			"type": "tool_use", "id": "call-1", "name": "Bash",
			"input": map[string]any{"command": `hc send t7 "Count every osprey nest"`},
		}}, "2026-10-01T10:00:01Z"),
	)
	require.NoError(t, os.WriteFile(filepath.Join(claudeRoot, "project", "sender.jsonl"), []byte(sender), 0o600))
	receiver := testjsonl.JoinJSONL(
		testjsonl.CodexSessionMetaJSON(receiverID, "/workspace/project", "codex_cli_rs", "2026-10-01T09:00:00Z"),
		testjsonl.CodexMsgJSON("user", `<hc from="t3 lead">Count every osprey nest</hc>`, "2026-10-01T10:00:05Z"),
		testjsonl.CodexMsgJSON("assistant", "Counting.", "2026-10-01T10:00:06Z"),
	)
	require.NoError(t, os.WriteFile(filepath.Join(codexRoot, "rollout-2026-10-01T09-00-00-"+receiverID+".jsonl"), []byte(receiver), 0o600))
	database := dbtest.OpenTestDB(t)
	engine := sync.NewEngine(t.Context(), database, sync.EngineConfig{
		AgentDirs: map[parser.AgentType][]string{
			parser.AgentClaude: {claudeRoot}, parser.AgentCodex: {codexRoot},
		},
		Machine: "local",
	})
	t.Cleanup(func() { engine.Close() })
	require.Zero(t, engine.SyncAll(t.Context(), nil).Failed)

	call := 0
	fromSender, err := peerlink.Find(t.Context(), database.Reader(), "sender", 1, &call)
	require.NoError(t, err)
	assert.Equal(t, []peerlink.Link{{SessionID: "codex:" + receiverID, Agent: "codex", Ordinal: 0}}, fromSender)

	fromReceiver, err := peerlink.Find(t.Context(), database.Reader(), "codex:"+receiverID, 0, nil)
	require.NoError(t, err)
	assert.Equal(t, []peerlink.Link{{SessionID: "sender", Agent: "claude", Ordinal: 1}}, fromReceiver)

	for _, id := range []string{"sender", "codex:" + receiverID} {
		session, err := database.GetSession(t.Context(), id)
		require.NoError(t, err)
		require.NotNil(t, session, id)
		assert.Nil(t, session.ParentSessionID, id)
	}
}
