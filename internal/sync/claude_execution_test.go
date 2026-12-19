package sync_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/testjsonl"
)

// Full parse (first sync) meets a torn tail; the tail then completes.
func TestClaudeFullParseTornTailThenCompleted(t *testing.T) {
	env := setupSingleAgentTestEnv(t, parser.AgentClaude)
	next := testjsonl.ClaudeUserJSON("more", "2024-01-01T00:00:02Z")
	initial := testjsonl.JoinJSONL(testjsonl.ClaudeUserJSON("question", tsZero), testjsonl.ClaudeAssistantJSON("answer", tsZeroS1))
	path := env.writeClaudeSession(t, "proj", "torn2.jsonl", initial+next[:len(next)/2])
	require.Equal(t, 1, env.engine.SyncAll(t.Context(), nil).Synced)
	partial, err := env.db.GetSessionFull(t.Context(), "torn2")
	require.NoError(t, err)
	require.Empty(t, partial.ExecutionEvidenceJSON)
	appendClaudeSplitLines(t, path, next[len(next)/2:])
	env.engine.SyncPaths([]string{path})
	stored, err := env.db.GetSessionFull(t.Context(), "torn2")
	require.NoError(t, err)
	require.NotNil(t, stored)
	require.Equal(t, 3, stored.MessageCount)
	evidence, trusted := db.ExecutionEvidence(*stored)
	require.True(t, trusted)
	require.Empty(t, evidence, "no record was lost; evidence=%v", evidence)
}

type claudeStoredEvent struct {
	toolUseID, startedAt, timestamp, processID string
	terminal                                   bool
}

func claudeStoredEvents(t *testing.T, env *testEnv, id string) []claudeStoredEvent {
	t.Helper()
	var events []claudeStoredEvent
	for _, m := range fetchMessages(t, env.db, id) {
		for _, call := range m.ToolCalls {
			for _, event := range call.ResultEvents {
				events = append(events, claudeStoredEvent{
					toolUseID: call.ToolUseID,
					startedAt: call.StartedAt,
					timestamp: event.Timestamp,
					processID: event.ProcessID,
					terminal:  event.Terminal,
				})
			}
		}
	}
	return events
}

func claudeExecutionLines() []string {
	return []string{
		`{"type":"user","uuid":"u1","timestamp":"2024-01-01T00:00:00.100Z","message":{"role":"user","content":"run it"}}`,
		`{"type":"assistant","uuid":"a1","parentUuid":"u1","timestamp":"2024-01-01T00:00:01.200Z","message":{"id":"m1","role":"assistant","model":"claude-x","content":[{"type":"tool_use","id":"tool-1","name":"Bash","input":{"command":"kata list"}}],"stop_reason":"tool_use"}}`,
		`{"type":"user","uuid":"r1","parentUuid":"a1","timestamp":"2024-01-01T00:00:03.300Z","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tool-1","content":"ok"}]}}`,
	}
}

func TestClaudeIncrementalResultMatchesFullParse(t *testing.T) {
	lines := claudeExecutionLines()
	inc := setupSingleAgentTestEnv(t, parser.AgentClaude)
	path := inc.writeClaudeSession(t, "proj", "split.jsonl", lines[0]+"\n"+lines[1]+"\n")
	require.Equal(t, 1, inc.engine.SyncAll(t.Context(), nil).Synced)
	appendClaudeSplitLines(t, path, lines[2])
	inc.engine.SyncPaths([]string{path})
	full := setupSingleAgentTestEnv(t, parser.AgentClaude)
	full.writeClaudeSession(t, "proj", "split.jsonl", lines[0]+"\n"+lines[1]+"\n"+lines[2]+"\n")
	require.Equal(t, 1, full.engine.SyncAll(t.Context(), nil).Synced)
	require.Equal(t, claudeStoredEvents(t, full, "split"), claudeStoredEvents(t, inc, "split"))
}

// A malformed record at the end of one read has no following timestamp yet. Once
// later records arrive, the gap must be bounded the same way a full parse bounds it.
func TestClaudeIncrementalGapClosedByLaterRecords(t *testing.T) {
	a := testjsonl.ClaudeUserJSON("question", "2024-01-01T00:00:00.100Z")
	b := testjsonl.ClaudeAssistantJSON("answer", "2024-01-01T00:00:01.200Z")
	c := testjsonl.ClaudeUserJSON("more", "2024-01-01T00:00:09.300Z")
	inc := setupSingleAgentTestEnv(t, parser.AgentClaude)
	path := inc.writeClaudeSession(t, "proj", "gap.jsonl", a+"\n"+b+"\n")
	require.Equal(t, 1, inc.engine.SyncAll(t.Context(), nil).Synced)
	appendClaudeSplitLines(t, path, "not json")
	inc.engine.SyncPaths([]string{path})
	open, err := inc.db.GetSessionFull(t.Context(), "gap")
	require.NoError(t, err)
	require.True(t, open.LastWriteIncremental)
	require.Contains(t, open.ExecutionEvidenceJSON, `"kind":"gap"`)
	appendClaudeSplitLines(t, path, c)
	inc.engine.SyncPaths([]string{path})
	full := setupSingleAgentTestEnv(t, parser.AgentClaude)
	full.writeClaudeSession(t, "proj", "gap.jsonl", a+"\n"+b+"\nnot json\n"+c+"\n")
	require.Equal(t, 1, full.engine.SyncAll(t.Context(), nil).Synced)
	si, err := inc.db.GetSessionFull(t.Context(), "gap")
	require.NoError(t, err)
	sf, err := full.db.GetSessionFull(t.Context(), "gap")
	require.NoError(t, err)
	require.Equal(t, sf.ExecutionEvidenceJSON, si.ExecutionEvidenceJSON)
}

func TestClaudeExecutionEverySplit(t *testing.T) {
	lines := append(claudeExecutionLines(), "{bad}",
		`{"type":"assistant","uuid":"a2","parentUuid":"r1","timestamp":"2024-01-01T00:00:04Z","message":{"id":"m2","role":"assistant","content":[{"type":"tool_use","id":"tool-2","name":"Bash","input":{"command":"sleep 5"}}]}}`,
		`{"type":"user","uuid":"r2","parentUuid":"a2","timestamp":"2024-01-01T00:00:05Z","toolUseResult":{"backgroundTaskId":"job"},"message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tool-2","content":"started"}]}}`)
	tail := `{"type":"user","uuid":"u3","parentUuid":"r2","timestamp":"2024-01-01T00:00:06Z","message":{"role":"user","content":"next"}}`
	raw := strings.Join(lines, "\n") + "\n" + tail + "\n"
	full := setupSingleAgentTestEnv(t, parser.AgentClaude)
	full.writeClaudeSession(t, "proj", "split.jsonl", raw)
	require.Equal(t, 1, full.engine.SyncAll(t.Context(), nil).Synced)
	want, err := full.db.GetSessionFull(t.Context(), "split")
	require.NoError(t, err)
	require.Contains(t, want.ExecutionEvidenceJSON, `"end":"2024-01-01T00:00:04Z"`)
	events := claudeStoredEvents(t, full, "split")
	require.Len(t, events, 2)
	require.True(t, events[0].terminal)
	require.False(t, events[1].terminal)
	require.Equal(t, "job", events[1].processID)
	lines = append(lines, tail[:len(tail)/2])
	for i := range lines {
		t.Run(strconv.Itoa(i+1), func(t *testing.T) {
			prefix := strings.Join(lines[:i+1], "\n")
			if i < len(lines)-1 {
				prefix += "\n"
			}
			inc := setupSingleAgentTestEnv(t, parser.AgentClaude)
			path := inc.writeClaudeSession(t, "proj", "split.jsonl", prefix)
			require.Equal(t, 1, inc.engine.SyncAll(t.Context(), nil).Synced)
			appendClaudeSplitLines(t, path, strings.TrimSuffix(raw[len(prefix):], "\n"))
			inc.engine.SyncPaths([]string{path})
			got, err := inc.db.GetSessionFull(t.Context(), "split")
			require.NoError(t, err)
			require.Equal(t, want.ExecutionEvidenceJSON, got.ExecutionEvidenceJSON)
			require.Equal(t, events, claudeStoredEvents(t, inc, "split"))
		})
	}
}
