package parser

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTerminalProtocols(t *testing.T) {
	for _, output := range []string{"ok", "Exit code: 0\nWall time: 1", `{"output":"ok","metadata":{"exit_code":0}}`, "Process running with session ID 7\nProcess exited with code 0"} {
		t.Run(output, func(t *testing.T) {
			_, terminal := shellResultEvidence(output)
			require.True(t, terminal, output)
		})
	}
	t.Run("envelope process", func(t *testing.T) {
		id, _ := shellResultEvidence(`{"output":"Process running with session ID 7"}`)
		require.Equal(t, "7", id)
	})
}

func TestForegroundParsedResults(t *testing.T) {
	_, messages := runClaudeParserTest(t, "foreground.jsonl", `{"type":"assistant","uuid":"a","timestamp":"2026-01-01T00:00:00.123Z","message":{"content":[{"type":"tool_use","id":"x","name":"Bash","input":{"command":"true"}}]}}`+"\n"+`{"type":"user","uuid":"b","parentUuid":"a","timestamp":"2026-01-01T00:00:01.123Z","message":{"content":[{"type":"tool_result","tool_use_id":"x","content":"ok"}]}}`+"\n")
	require.True(t, messages[len(messages)-1].ToolResults[0].Terminal)
}

func TestDroppedBranchTerminal(t *testing.T) {
	session, _ := runClaudeParserTest(t, "branch.jsonl", `{"type":"user","uuid":"u","timestamp":"2026-01-01T00:00:00.123Z","message":{"content":"run"}}
{"type":"assistant","uuid":"old","parentUuid":"u","timestamp":"2026-01-01T00:00:01.123Z","message":{"id":"old","model":"model-b","content":[{"type":"tool_use","id":"x","name":"Bash","input":{"command":"true"}}]}}
{"type":"user","uuid":"result","parentUuid":"old","timestamp":"2026-01-01T00:00:02.123Z","message":{"content":[{"type":"tool_result","tool_use_id":"x","content":"ok"}]}}
{"type":"assistant","uuid":"kept","parentUuid":"u","timestamp":"2026-01-01T00:00:03.123Z","message":{"id":"kept","model":"model-a","content":[{"type":"text","text":"retry"}]}}
`)
	require.Len(t, session.ExecutionEvidence, 1)
	require.False(t, session.ExecutionEvidence[0].End.IsZero())
}

func TestGapNeighbors(t *testing.T) {
	for _, agent := range []string{"claude", "codex"} {
		t.Run(agent, func(t *testing.T) {
			raw := `{"type":"user","uuid":"a","timestamp":"2026-01-01T00:00:00.123Z","message":{"content":"first"}}
{bad}
{"type":"user","uuid":"b","parentUuid":"a","timestamp":"2026-01-01T00:00:02.123Z","message":{"content":"last"}}
`
			var evidence []ExecutionEvidence
			if agent == "claude" {
				session, _ := runClaudeParserTest(t, "gap.jsonl", raw)
				evidence = session.ExecutionEvidence
			} else {
				session, _ := runCodexParserTest(t, "gap.jsonl", `{"type":"session_meta","payload":{"id":"gap","cwd":"/workspace"}}
{"type":"response_item","timestamp":"2026-01-01T00:00:00.123Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"first"}]}}
{bad}
{"type":"response_item","timestamp":"2026-01-01T00:00:02.123Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"last"}]}}
`, false)
				evidence = session.ExecutionEvidence
			}
			require.Len(t, evidence, 1)
			require.False(t, evidence[0].Start.IsZero())
			require.False(t, evidence[0].End.IsZero())
		})
	}
}

func TestClaudeIncrementalSkippedEvidence(t *testing.T) {
	path := createTestFile(t, "tail.jsonl", "{bad}\n"+`{"type":"user","uuid":"u","timestamp":"2026-01-01T00:00:01.123Z","message":{"content":"next"}}`+"\n")
	var evidence []ExecutionEvidence
	_, _, _, _, err := claudeParseSessionFrom(t.Context(), path, 0, claudeIncrementalScan{evidence: &evidence})
	require.NoError(t, err)
	require.Len(t, evidence, 1)
	require.False(t, evidence[0].End.IsZero())
}

func TestPiAsyncResultProtocol(t *testing.T) {
	for _, state := range []string{"running", "completed"} {
		t.Run(state, func(t *testing.T) {
			line := `{"timestamp":"2026-01-01T00:00:01.123Z","message":{"role":"toolResult","toolCallId":"x","content":[{"type":"text","text":"output"}],"details":{"async":{"state":"` + state + `","jobId":"job-7","type":"bash"}}}}`
			message := parsePiToolResultMessage(line, 0, "r", "")
			messages := []ParsedMessage{*message}
			markExecutionResults(messages, false)
			require.Equal(t, state != "running", messages[0].ToolResults[0].Terminal)
		})
	}
}

func TestClaudeResultBackgroundProtocol(t *testing.T) {
	_, messages := runClaudeParserTest(t, "background.jsonl", `{"type":"assistant","uuid":"a","timestamp":"2026-01-01T00:00:00.123Z","message":{"content":[{"type":"tool_use","id":"x","name":"Bash","input":{"command":"sleep 100"}}]}}
{"type":"user","uuid":"b","parentUuid":"a","timestamp":"2026-01-01T00:00:01.123Z","message":{"content":[{"type":"tool_result","tool_use_id":"x","content":"backgrounded"}]},"toolUseResult":{"backgroundTaskId":"job-7"}}
`)
	require.False(t, messages[len(messages)-1].ToolResults[0].Terminal)
	require.Equal(t, "job-7", messages[len(messages)-1].ToolResults[0].ProcessID)
}

func TestCountingReaderDefaultCounts(t *testing.T) {
	path := createTestFile(t, "count.jsonl", "{bad}\n{}\n")
	_, skipped, err := readJSONLFromCounting(t.Context(), path, 0, 0, func(string) {})
	require.NoError(t, err)
	require.Zero(t, skipped)
}

func TestClaudeIncrementalPartialGap(t *testing.T) {
	path := createTestFile(t, "partial.jsonl", `{"type":"user","uuid":"u","timestamp":"2026-01-01T00:00:01.123Z","message":{"content":"next"}}`+"\n{partial")
	var evidence []ExecutionEvidence
	_, _, _, consumed, err := claudeParseSessionFrom(t.Context(), path, 0, claudeIncrementalScan{evidence: &evidence})
	require.NoError(t, err)
	require.Positive(t, consumed)
	require.Empty(t, evidence)
}

func TestProtocolMarkersExcludeStdout(t *testing.T) {
	for _, output := range []string{`{"session_id":7,"output":"Process exited with code 0"}`, "Process running with session ID 7\nOutput:\nProcess exited with code 0", "Script running with cell ID c\nFinal output:\nScript completed"} {
		t.Run(output, func(t *testing.T) {
			_, terminal := shellResultEvidence(output)
			require.False(t, terminal)
		})
	}
}

func TestClaudeDroppedBranchRepeatedCallID(t *testing.T) {
	raw := `{"type":"user","uuid":"u","timestamp":"2026-01-01T00:00:00.123Z","message":{"content":"run"}}
{"type":"assistant","uuid":"a","parentUuid":"u","timestamp":"2026-01-01T00:00:01.123Z","message":{"id":"a","content":[{"type":"tool_use","id":"x","name":"Bash","input":{"command":"true"}}]}}
{"type":"user","uuid":"r1","parentUuid":"a","timestamp":"2026-01-01T00:00:02.123Z","message":{"content":[{"type":"tool_result","tool_use_id":"x","content":"first"}]}}
{"type":"assistant","uuid":"b","parentUuid":"r1","timestamp":"2026-01-01T00:00:03.123Z","message":{"id":"b","content":[{"type":"tool_use","id":"x","name":"Bash","input":{"command":"true"}}]}}
{"type":"user","uuid":"r2","parentUuid":"b","timestamp":"2026-01-01T00:00:04.123Z","message":{"content":[{"type":"tool_result","tool_use_id":"x","content":"second"}]}}
{"type":"assistant","uuid":"kept","parentUuid":"u","timestamp":"2026-01-01T00:00:05.123Z","message":{"id":"kept","content":[{"type":"text","text":"retry"}]}}
`
	session, _ := runClaudeParserTest(t, "retry.jsonl", raw)
	require.Len(t, session.ExecutionEvidence, 2)
	require.Equal(t, "2026-01-01T00:00:02.123Z", session.ExecutionEvidence[0].End.Format(time.RFC3339Nano))
	require.Equal(t, "2026-01-01T00:00:04.123Z", session.ExecutionEvidence[1].End.Format(time.RFC3339Nano))
}

func TestClaudeDroppedBranchAmbiguousCallID(t *testing.T) {
	raw := `{"type":"user","uuid":"u","timestamp":"2026-01-01T00:00:00.123Z","message":{"content":"run"}}
{"type":"assistant","uuid":"old","parentUuid":"u","timestamp":"2026-01-01T00:00:01.123Z","message":{"id":"old","content":[{"type":"tool_use","id":"x","name":"Bash","input":{"command":"true"}},CALL]}}
{"type":"user","uuid":"result","parentUuid":"old","timestamp":"2026-01-01T00:00:02.123Z","message":{"content":[{"type":"tool_result","tool_use_id":"x","content":"first"},{"type":"tool_result","tool_use_id":"x","content":"second"}]}}
{"type":"assistant","uuid":"kept","parentUuid":"u","timestamp":"2026-01-01T00:00:03.123Z","message":{"id":"kept","content":[{"type":"text","text":"retry"}]}}
`
	raw = strings.ReplaceAll(raw, "CALL", `{"type":"tool_use","id":"x","name":"Bash","input":{"command":"false"}}`)
	session, _ := runClaudeParserTest(t, "ambiguous.jsonl", raw)
	require.Len(t, session.ExecutionEvidence, 2)
	for _, evidence := range session.ExecutionEvidence {
		require.True(t, evidence.End.IsZero())
	}
}

func TestCodexUnterminatedTailHasNoGap(t *testing.T) {
	session, _ := runCodexParserTest(t, "partial.jsonl", `{"type":"session_meta","payload":{"id":"partial","cwd":"/workspace"}}
{"type":"response_item","timestamp":"2026-01-01T00:00:00.123Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"first"}]}}
{partial`, false)
	require.Empty(t, session.ExecutionEvidence)
}
