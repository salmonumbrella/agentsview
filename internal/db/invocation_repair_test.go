package db

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSubagentRepairPending(t *testing.T) {
	d := testDB(t)
	pending, err := d.SubagentRepairPending(t.Context())
	require.NoError(t, err)
	require.False(t, pending)
	require.NoError(t, d.SetSyncState(t.Context(), subagentParentRepairQueueStateKey, `["synthetic-child"]`))
	pending, err = d.SubagentRepairPending(t.Context())
	require.NoError(t, err)
	require.True(t, pending)
}

func TestSubagentRepairPendingForFamily(t *testing.T) {
	d := testDB(t)
	ctx := t.Context()
	require.NoError(t, d.SetSyncState(ctx, subagentParentRepairQueueStateKey, `["legacy"]`))
	_, err := d.getWriter().ExecContext(ctx, `INSERT INTO subagent_parent_repair_queue(session_id) VALUES ('child')`)
	require.NoError(t, err)
	_, err = d.getWriter().ExecContext(ctx, `INSERT INTO subagent_parent_cleanup_queue(session_id) VALUES ('cleanup')`)
	require.NoError(t, err)
	for _, id := range []string{"legacy", "child", "cleanup", "unrelated"} {
		pending, err := d.SubagentRepairPendingFor(ctx, []string{"root", id})
		require.NoError(t, err)
		require.Equal(t, id != "unrelated", pending, id)
	}
}

func TestSubagentRepairPendingForFailedContinuation(t *testing.T) {
	d := testDB(t)
	ctx := t.Context()
	write := SessionBatchWrite{
		Session:               Session{ID: "agent-worker", Project: "project", Agent: "claude", Machine: "local"},
		Messages:              []Message{{SessionID: "agent-worker", Ordinal: 0, Role: "user", Content: "previous transcript"}},
		ClaudeSubagentSources: []string{"/sources/first.jsonl", "/sources/next.jsonl"},
		ReplaceMessages:       true,
	}
	result, err := d.WriteSessionBatchContext(ctx, []SessionBatchWrite{write})
	require.NoError(t, err)
	require.Equal(t, 1, result.WrittenSessions)
	require.NoError(t, d.ReplaceSourceFailures(ctx, map[string]SourceFailure{"/sources/next.jsonl?agent=claude": {Missing: true}}))
	pending, err := d.SubagentRepairPendingFor(ctx, []string{"root", "agent-worker"})
	require.NoError(t, err)
	require.True(t, pending)
	pending, err = d.SubagentRepairPendingFor(ctx, []string{"other"})
	require.NoError(t, err)
	require.False(t, pending)
	require.NoError(t, d.ReplaceSourceFailures(ctx, nil))
	pending, err = d.SubagentRepairPendingFor(ctx, []string{"root", "agent-worker"})
	require.NoError(t, err)
	require.False(t, pending)
}
