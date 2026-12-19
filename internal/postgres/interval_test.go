package postgres

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/ingest"
)

func TestExecutionEvidencePushFingerprint(t *testing.T) {
	session := db.Session{ID: "evidence", Agent: "codex"}
	before := sessionPushFingerprint(session, "machine", "", "", "", "")
	session.ExecutionEvidenceJSON = `[{"kind":"gap","reason":"skipped_record"}]`
	after := sessionPushFingerprint(session, "machine", "", "", "", "")
	require.NotEqual(t, before, after)
}

func TestExecutionEvidenceRawPayload(t *testing.T) {
	prepared := ingest.PreparedSession{Session: db.Session{ID: "evidence"}, Messages: []db.Message{{Ordinal: 0, Role: "assistant", ToolCalls: []db.ToolCall{{ToolName: "Bash", ResultEvents: []db.ToolResultEvent{{Source: "function_call_output", Content: "done", Terminal: true, ProcessID: "7"}}}}}}}
	prepared.Session.ExecutionEvidenceJSON = `[{"kind":"gap","reason":"skipped_record"}]`
	encoded, err := encodeRawPayload(prepared)
	require.NoError(t, err)
	restored, err := decodeRawPayload(encoded)
	require.NoError(t, err)
	require.Equal(t, prepared.Session.ExecutionEvidenceJSON, restored.Session.ExecutionEvidenceJSON)
	require.True(t, restored.Messages[0].ToolCalls[0].ResultEvents[0].Terminal)
	require.Equal(t, "7", restored.Messages[0].ToolCalls[0].ResultEvents[0].ProcessID)
}

func TestExecutionEvidenceRawParity(t *testing.T) {
	legacy := sampleRawParitySnapshot()
	hosted := sampleRawParitySnapshot()
	hosted.Session.ExecutionEvidenceJSON = `[{"kind":"gap","reason":"skipped_record"}]`
	require.NotEmpty(t, hosted.Messages[0].ToolCalls[0].ResultEvents)
	hosted.Messages[0].ToolCalls[0].ResultEvents[0].Terminal = true
	hosted.Messages[0].ToolCalls[0].ResultEvents[0].ProcessID = "7"
	diff, err := compareRawParitySnapshots(legacy, hosted, sampleRawToLegacyMap(), false)
	require.NoError(t, err)
	require.Contains(t, diff.Differing, "sessions.execution_evidence")
	require.Contains(t, diff.Differing, "tool_result_events.terminal")
	require.Contains(t, diff.Differing, "tool_result_events.process_id")
}
