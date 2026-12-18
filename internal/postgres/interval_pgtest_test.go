//go:build pgtest

package postgres

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
)

func TestIntervalPushRoundTrip(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const schema = pgPushTestSchema
	pg, err := Open(ctx, testPGSchemaURL(t, schema), schema, true)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pg.Close() })
	require.NoError(t, EnsureSchema(ctx, pg, schema))
	local, err := db.Open(ctx, filepath.Join(t.TempDir(), "archive.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = local.Close() })
	require.NoError(t, local.UpsertSession(ctx, db.Session{ExecutionEvidenceJSON: `[{"kind":"gap","reason":"skipped_record"}]`, ID: "interval", Agent: "claude", Machine: "machine", MessageCount: 1}))
	require.NoError(t, local.InsertMessages(ctx, []db.Message{{SessionID: "interval", Ordinal: 0, Role: "assistant", ToolCalls: []db.ToolCall{{ToolName: "Bash", ToolUseID: "x", StartedAt: "2026-01-01T00:00:00.123456Z", PairingUnresolved: true, ResultEvents: []db.ToolResultEvent{{Source: "function_call_output", Terminal: true, ProcessID: "7"}}}}}}))
	syncer := &Sync{pg: pg, local: local, machine: "machine", schema: schema, schemaDone: true}
	_, err = syncer.Push(ctx, true, nil)
	require.NoError(t, err)
	var executionEvidence string
	require.NoError(t, pg.QueryRowContext(ctx, `SELECT execution_evidence FROM sessions WHERE id='interval'`).Scan(&executionEvidence))
	require.Equal(t, `[{"kind":"gap","reason":"skipped_record"}]`, executionEvidence)
	var terminal bool
	var processID string
	require.NoError(t, pg.QueryRowContext(ctx, `SELECT terminal,process_id FROM tool_result_events WHERE session_id='interval'`).Scan(&terminal, &processID))
	require.True(t, terminal)
	require.Equal(t, "7", processID)
	var start string
	var unresolved bool
	require.NoError(t, pg.QueryRowContext(ctx, `SELECT started_at,pairing_unresolved FROM tool_calls WHERE session_id='interval'`).Scan(&start, &unresolved))
	require.Equal(t, "2026-01-01T00:00:00.123456Z", start)
	require.True(t, unresolved)
}
