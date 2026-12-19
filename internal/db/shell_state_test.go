package db

import (
	"testing"
	"time"

	"go.kenn.io/agentsview/internal/parser"

	"github.com/stretchr/testify/require"
)

func TestShellCallStates(t *testing.T) {
	for _, tc := range []struct {
		name, start, end     string
		terminal, unresolved bool
		state                string
	}{
		{"bounded", "2026-01-01T00:00:00.123Z", "2026-01-01T00:00:01.123Z", true, false, ShellBounded},
		{"open", "2026-01-01T00:00:00.123Z", "2026-01-01T00:00:01.123Z", false, false, ShellOpen},
		{"missing", "", "", false, false, ShellUnusable},
		{"unresolved", "2026-01-01T00:00:00.123Z", "", false, true, ShellUnusable},
		{"reversed", "2026-01-01T00:00:02.123Z", "2026-01-01T00:00:01.123Z", true, false, ShellUnusable},
		{"imprecise", "2026-01-01T00:00:00Z", "", false, false, ShellUnusable},
		{"zero_fraction", "2026-01-01T00:00:00.000Z", "2026-01-01T00:00:01.000Z", true, false, ShellBounded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := []ToolCall{{ToolUseID: "x", ToolName: "Bash", Category: "Bash", StartedAt: tc.start, ResultEvents: []ToolResultEvent{{Terminal: tc.terminal, Timestamp: tc.end}}}}
			if tc.unresolved {
				calls = append(calls, ToolCall{ToolUseID: "x"})
			}
			states := ShellCallStates(calls)
			require.Len(t, states, 1)
			require.Equal(t, tc.state, states[0].State)
		})
	}
	running := ToolCall{ToolUseID: "running", ToolName: "exec_command", Category: "Bash", StartedAt: "2026-01-01T00:00:00.123Z", ResultEvents: []ToolResultEvent{{ProcessID: "7"}}}
	poll := ToolCall{ToolUseID: "poll", ToolName: "write_stdin", InputJSON: `{"session_id":7}`, StartedAt: "2026-01-01T00:00:01.123Z", ResultEvents: []ToolResultEvent{{Terminal: true, Timestamp: "2026-01-01T00:00:02.123Z"}}}
	require.Equal(t, ShellOpen, ShellCallStates([]ToolCall{running})[0].State)
	require.Equal(t, ShellBounded, ShellCallStates([]ToolCall{running, poll})[0].State)
	other := poll
	other.ToolName = "exec_command"
	other.Category = "Bash"
	other.InputJSON = `{"cmd":"kata list"}`
	unrelated := ShellCallStates([]ToolCall{running, other})
	require.Equal(t, ShellOpen, unrelated[0].State)
	require.Equal(t, ShellBounded, unrelated[1].State)
	for _, script := range []string{`await tools.write_stdin({session_id:7}); await tools.write_stdin({session_id:8});`, `await tools.write_stdin({session_id:7}); await tools.exec_command({cmd:"true"});`} {
		poll.ToolName = "exec"
		poll.InputJSON = script
		require.Equal(t, ShellOpen, ShellCallStates([]ToolCall{running, poll})[0].State)
	}
	ownEnd := running
	ownEnd.ResultEvents = []ToolResultEvent{{ProcessID: "7"}, {ProcessID: "8"}, {Terminal: true, Timestamp: "2026-01-01T00:00:02.123Z"}}
	require.Equal(t, ShellBounded, ShellCallStates([]ToolCall{ownEnd})[0].State)
	ownEnd.ResultEvents = []ToolResultEvent{{ProcessID: "7"}, {Terminal: true, Timestamp: "2026-01-01T00:00:04.123Z"}}
	earlierPoll := ToolCall{ToolUseID: "poll", ToolName: "write_stdin", InputJSON: `{"session_id":7}`, StartedAt: "2026-01-01T00:00:01.123Z", ResultEvents: []ToolResultEvent{{Terminal: true, Timestamp: "2026-01-01T00:00:02.123Z"}}}
	require.Equal(t, "2026-01-01T00:00:04.123Z", ShellCallStates([]ToolCall{ownEnd, earlierPoll})[0].End.Format(time.RFC3339Nano))
	invalidPoll := ToolCall{ToolUseID: "poll", ToolName: "write_stdin", InputJSON: `{"session_id":7}`, StartedAt: "2026-01-01T00:00:03.123Z", ResultEvents: []ToolResultEvent{{Terminal: true, Timestamp: "2026-01-01T00:00:02.123Z"}}}
	require.Equal(t, ShellOpen, ShellCallStates([]ToolCall{running, invalidPoll})[0].State)
}

func TestTerminalEvidencePersistence(t *testing.T) {
	d := testDB(t)
	ctx := t.Context()
	insertSession(t, d, "terminal", "project")
	insertMessages(t, d, Message{SessionID: "terminal", Role: "assistant", ToolCalls: []ToolCall{{ToolName: "Bash", ResultEvents: []ToolResultEvent{{Source: "function_call_output", Terminal: true, ProcessID: "7"}}}}})
	msgs, err := d.GetAllMessages(ctx, "terminal")
	require.NoError(t, err)
	require.True(t, msgs[0].ToolCalls[0].ResultEvents[0].Terminal)
	require.Equal(t, "7", msgs[0].ToolCalls[0].ResultEvents[0].ProcessID)
	copied := testDB(t)
	_, err = copied.CopyOrphanedDataFrom(ctx, d.Path())
	require.NoError(t, err)
	archived, err := copied.GetAllMessages(ctx, "terminal")
	require.NoError(t, err)
	require.True(t, archived[0].ToolCalls[0].ResultEvents[0].Terminal)
	require.Equal(t, "7", archived[0].ToolCalls[0].ResultEvents[0].ProcessID)
	first, err := d.ToolResultEventFingerprintWithTimestampNormalizer(ctx, "terminal", nil)
	require.NoError(t, err)
	_, err = d.getWriter().Exec(ctx, `UPDATE tool_result_events SET terminal=0`)
	require.NoError(t, err)
	next, err := d.ToolResultEventFingerprintWithTimestampNormalizer(ctx, "terminal", nil)
	require.NoError(t, err)
	require.NotEqual(t, first, next)
}

func TestExecutionEvidencePersistence(t *testing.T) {
	d := testDB(t)
	ctx := t.Context()
	evidence := []parser.ExecutionEvidence{{Kind: "gap", Start: time.Date(2026, 1, 1, 0, 0, 0, 123000000, time.UTC), Reason: "malformed_record"}, {Kind: "call", Mode: parser.ExecutionShell, Model: "model-b", Start: time.Date(2026, 1, 1, 0, 0, 1, 123000000, time.UTC), Reason: "dropped_branch"}}
	encoded := EncodeExecutionEvidence(evidence)
	session := Session{ID: "evidence", Agent: "codex", ExecutionEvidenceJSON: encoded}
	write := func(s Session) {
		result, err := d.WriteSessionBatchContext(ctx, []SessionBatchWrite{{Session: s, Messages: []Message{{SessionID: s.ID, Role: "user", Content: "test"}}, ReplaceMessages: true, DataVersion: 237}})
		require.NoError(t, err)
		require.Empty(t, result.Errors)
	}
	write(session)
	loaded, err := d.GetSessionFull(ctx, session.ID)
	require.NoError(t, err)
	require.Equal(t, evidence, trustedTestEvidence(t, *loaded))
	copyDB := testDB(t)
	_, err = copyDB.CopyOrphanedDataFrom(ctx, d.Path())
	require.NoError(t, err)
	copied, err := copyDB.GetSessionFull(ctx, session.ID)
	require.NoError(t, err)
	require.Equal(t, evidence, trustedTestEvidence(t, *copied))
	require.NoError(t, d.UpsertSession(ctx, Session{ID: session.ID, Agent: "codex"}))
	loaded, err = d.GetSessionFull(ctx, session.ID)
	require.NoError(t, err)
	require.Equal(t, encoded, loaded.ExecutionEvidenceJSON)
	session.ExecutionEvidenceJSON = ""
	write(session)
	loaded, err = d.GetSessionFull(ctx, session.ID)
	require.NoError(t, err)
	require.Empty(t, trustedTestEvidence(t, *loaded))
	_, trusted := ExecutionEvidence(Session{Agent: "codex", DataVersion: 237, ExecutionEvidenceJSON: "{bad"})
	require.False(t, trusted)
}

func trustedEvidence(agent string, version int, stored string) bool {
	_, ok := ExecutionEvidenceTrusted(agent, version, stored)
	return ok
}

func TestExecutionEvidenceTrusted(t *testing.T) {
	require.False(t, trustedEvidence("codex", 236, ""))
	require.True(t, trustedEvidence("codex", 237, ""))
	require.True(t, trustedEvidence("claude", 237, ""))
	require.True(t, trustedEvidence("pi", 237, ""))
	require.False(t, trustedEvidence("codex-cloud", 237, ""))
	require.False(t, trustedEvidence("cursor", 237, ""))
	require.False(t, trustedEvidence("codebuddy", 999, ""))
	require.Equal(t, dataVersionScopes[236], dataVersionScopes[237])
}

func TestExecutionEvidenceExportQueue(t *testing.T) {
	d := testDB(t)
	ctx := t.Context()
	seedArtifactOrigin(t, d)
	session := Session{ID: "evidence-export", Machine: "local", Agent: "codex"}
	require.NoError(t, d.UpsertSession(ctx, session))
	generation := func() int64 {
		var value int64
		require.NoError(t, d.getReader().QueryRowContext(ctx, `SELECT generation FROM artifact_export_queue WHERE session_id=?`, session.ID).Scan(&value))
		return value
	}
	first := generation()
	session.ExecutionEvidenceJSON = `[{"kind":"gap","reason":"skipped_record"}]`
	require.NoError(t, d.UpsertSession(ctx, session))
	second := generation()
	require.Greater(t, second, first)
	require.NoError(t, d.UpsertSession(ctx, session))
	require.Equal(t, second, generation())
}

func TestExecutionTrust(t *testing.T) {
	require.False(t, trustedEvidence("codex", CurrentDataVersion()+1, ""))
	require.False(t, trustedEvidence("codex", CurrentDataVersion(), "{bad"))
	require.True(t, trustedEvidence("codex", CurrentDataVersion(), `[{"kind":"gap"}]`))
}

func TestEmptyCallID(t *testing.T) {
	states := ShellCallStates([]ToolCall{{ToolName: "Bash", Category: "Bash", StartedAt: "2026-01-01T00:00:00.123Z"}})
	require.Len(t, states, 1)
	require.Equal(t, ShellUnusable, states[0].State)
}

func TestExecutionEvidenceIncrementalAppend(t *testing.T) {
	d := testDB(t)
	ctx := t.Context()
	insertSession(t, d, "incremental-evidence", "project", func(s *Session) { s.Agent = "claude" })
	require.NoError(t, d.SetSessionDataVersion(ctx, "incremental-evidence", CurrentDataVersion()))
	first := parser.ExecutionEvidence{Kind: "gap", Reason: "skipped_record"}
	_, err := d.WriteSessionIncremental(ctx, "incremental-evidence", nil, IncrementalSessionUpdate{ExecutionEvidence: []parser.ExecutionEvidence{first}})
	require.NoError(t, err)
	loaded, err := d.GetSessionFull(ctx, "incremental-evidence")
	require.NoError(t, err)
	require.Equal(t, []parser.ExecutionEvidence{first}, trustedTestEvidence(t, *loaded))
	_, err = d.WriteSessionIncremental(ctx, "incremental-evidence", nil, IncrementalSessionUpdate{ExecutionEvidence: []parser.ExecutionEvidence{first}})
	require.NoError(t, err)
	loaded, err = d.GetSessionFull(ctx, "incremental-evidence")
	require.NoError(t, err)
	require.Equal(t, []parser.ExecutionEvidence{first}, trustedTestEvidence(t, *loaded))
	second := parser.ExecutionEvidence{Kind: "gap", Reason: "another_record"}
	_, err = d.WriteSessionIncremental(ctx, "incremental-evidence", nil, IncrementalSessionUpdate{ExecutionEvidence: []parser.ExecutionEvidence{second}})
	require.NoError(t, err)
	loaded, err = d.GetSessionFull(ctx, "incremental-evidence")
	require.NoError(t, err)
	require.Equal(t, []parser.ExecutionEvidence{first, second}, trustedTestEvidence(t, *loaded))
}

func TestShellCallStatesTrustsStoredDetachedTerminalFlag(t *testing.T) {
	for _, terminal := range []bool{false, true} {
		call := ToolCall{ToolUseID: "detached", ToolName: "Bash", Category: "Bash", InputJSON: `{"command":"nohup sleep 1"}`, StartedAt: "2026-01-01T00:00:00.123Z", ResultEvents: []ToolResultEvent{{Terminal: terminal, Timestamp: "2026-01-01T00:00:01.123Z"}}}
		states := ShellCallStates([]ToolCall{call})
		require.Len(t, states, 1)
		want := ShellOpen
		if terminal {
			want = ShellBounded
		}
		require.Equal(t, want, states[0].State)
	}
}

func trustedTestEvidence(t *testing.T, session Session) []parser.ExecutionEvidence {
	t.Helper()
	evidence, trusted := ExecutionEvidence(session)
	require.True(t, trusted)
	return evidence
}

func TestExecutionEvidenceIncrementalRejectsUntrusted(t *testing.T) {
	for _, raw := range []string{"", "{bad"} {
		d := testDB(t)
		insertSession(t, d, "untrusted", "project", func(s *Session) { s.Agent = "claude"; s.ExecutionEvidenceJSON = raw })
		if raw != "" {
			require.NoError(t, d.SetSessionDataVersion(t.Context(), "untrusted", CurrentDataVersion()))
		}
		_, err := d.WriteSessionIncremental(t.Context(), "untrusted", nil, IncrementalSessionUpdate{ExecutionEvidence: []parser.ExecutionEvidence{{Kind: "gap"}}})
		require.ErrorContains(t, err, "untrusted stored execution evidence")
	}
}

func TestPendingContentClearsExecutionEvidence(t *testing.T) {
	d := testDB(t)
	session := Session{ID: "reparsed", Agent: "claude", ExecutionEvidenceJSON: `[{"kind":"gap"}]`}
	require.NoError(t, d.UpsertSession(t.Context(), session))
	session.ExecutionEvidenceJSON = ""
	_, err := d.UpsertSessionPendingContent(t.Context(), session)
	require.NoError(t, err)
	stored, err := d.GetSessionFull(t.Context(), session.ID)
	require.NoError(t, err)
	require.Empty(t, stored.ExecutionEvidenceJSON)
}
