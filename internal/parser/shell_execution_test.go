package parser

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestShellExecutionEvidence(t *testing.T) {
	for _, tc := range []struct {
		output, id string
		terminal   bool
	}{
		{"Process running with session ID 7", "7", false},
		{"Process exited with code 0\nOutput:\nok", "", true},
		{"Script completed\nOutput:\nok", "", true},
		{"ok", "", true},
		{`[{"type":"input_text","text":"Script completed"},{"type":"input_text","text":"{\"output\":\"Process running with session ID 7\"}"}]`, "7", false},
		{"Process running with session ID 7\nProcess running with session ID 8", "", false},
		{"Process running with session ID 7\nScript completed", "7", true},
	} {
		t.Run(tc.output, func(t *testing.T) {
			require.Equal(t, tc.id, ResultProcessID(tc.output, ""))
			require.Equal(t, tc.terminal, ResultTerminal(tc.output))
		})
	}
	for _, input := range []string{`{"command":"sleep 1 &"}`, `{"command":"nohup sleep 1"}`, `{"command":"setsid sleep 1"}`, `{"run_in_background":true}`} {
		require.True(t, DetachedCommand(input), input)
	}
	require.False(t, DetachedCommand(`{"command":"echo done"}`))
	for _, tc := range []struct{ name, category, input, mode string }{
		{"exec", "Bash", "", ExecutionCode}, {"eval", "Tool", "", ExecutionCode}, {"execute_code", "Tool", "", ExecutionCode}, {"wait", "Tool", `{"cell_id":"c"}`, ExecutionCode}, {"Bash", "Bash", "", ExecutionShell}, {"Read", "Read", "", ""},
	} {
		require.Equal(t, tc.mode, ExecutionMode(tc.name, tc.category, tc.input))
	}
}

func TestPiExecutionGaps(t *testing.T) {
	const header = `{"type":"session","id":"gap","cwd":"/workspace"}` + "\n"
	const first = `{"type":"message","id":"first","timestamp":"2026-01-01T00:00:00.123Z","message":{"role":"user","content":[{"type":"text","text":"first"}]}}` + "\n"
	const last = `{"type":"message","id":"last","timestamp":"2026-01-01T00:00:02.123Z","message":{"role":"user","content":[{"type":"text","text":"last"}]}}` + "\n"
	sess, _ := runPiParserTest(t, header+first+"{bad}\n"+last)
	require.Equal(t, 1, sess.MalformedLines)
	require.Len(t, sess.ExecutionEvidence, 1)
	require.Equal(t, "gap", sess.ExecutionEvidence[0].Kind)
	require.Equal(t, "2026-01-01T00:00:00.123Z", sess.ExecutionEvidence[0].Start.Format(time.RFC3339Nano))
	require.Equal(t, "2026-01-01T00:00:02.123Z", sess.ExecutionEvidence[0].End.Format(time.RFC3339Nano))
	tail, _ := runPiParserTest(t, header+first+"{partial")
	require.Zero(t, tail.MalformedLines)
	require.Len(t, tail.ExecutionEvidence, 1)
	require.True(t, tail.ExecutionEvidence[0].End.IsZero())
	reversed, _ := runPiParserTest(t, header+last+"{bad}\n"+first)
	require.True(t, reversed.ExecutionEvidence[0].Start.IsZero())
	require.True(t, reversed.ExecutionEvidence[0].End.IsZero())
}

func TestClaudeDroppedExecutionEvidence(t *testing.T) {
	for _, stamp := range []string{`,"timestamp":"2026-01-01T00:00:01.123Z"`, ""} {
		transcript := `{"type":"user","uuid":"u1","timestamp":"2026-01-01T00:00:00.123Z","message":{"content":"run"}}` + "\n" +
			`{"type":"assistant","uuid":"old","parentUuid":"u1"` + stamp + `,"message":{"id":"old-message","model":"model-b","content":[{"type":"tool_use","id":"call-b","name":"Bash","input":{"command":"true"}}]}}` + "\n" +
			`{"type":"assistant","uuid":"kept","parentUuid":"u1","timestamp":"2026-01-01T00:00:02.123Z","message":{"id":"kept-message","model":"model-a","content":[{"type":"text","text":"retry"}]}}` + "\n"
		sess, msgs := runClaudeParserTest(t, "branch.jsonl", transcript)
		require.Len(t, sess.ExecutionEvidence, 1)
		if stamp == "" {
			require.Equal(t, "gap", sess.ExecutionEvidence[0].Kind)
		} else {
			require.Equal(t, "call", sess.ExecutionEvidence[0].Kind)
			require.Equal(t, ExecutionShell, sess.ExecutionEvidence[0].Mode)
			require.Equal(t, "model-b", sess.ExecutionEvidence[0].Model)
			require.True(t, sess.ExecutionEvidence[0].End.IsZero())
		}
		for _, msg := range msgs {
			require.Empty(t, msg.ToolCalls)
		}
	}
}

func TestExecutionTailRejectsLostRecords(t *testing.T) {
	for _, input := range []string{"{}\n{bad}\n{}\n", strings.Repeat("x", maxLineSize+1) + "\n{}\n"} {
		_, err := readCodexJSONLReaderContext(t.Context(), strings.NewReader(input), func(string) {})
		require.True(t, IsIncrementalFullParseFallback(err))
	}
}

func TestExecutionEvidenceOversizedRecords(t *testing.T) {
	oversized := strings.Repeat("x", maxLineSize+1) + "\n"
	for _, agent := range []string{"claude", "codex", "pi"} {
		t.Run(agent, func(t *testing.T) {
			var evidence []ExecutionEvidence
			switch agent {
			case "claude":
				sess, _ := runClaudeParserTest(t, "oversized.jsonl", `{"type":"user","uuid":"u1","timestamp":"2026-01-01T00:00:00.123Z","message":{"content":"run"}}`+"\n"+oversized+`{"type":"assistant","uuid":"a1","parentUuid":"u1","timestamp":"2026-01-01T00:00:01.123Z","message":{"content":"done"}}`+"\n")
				evidence = sess.ExecutionEvidence
			case "codex":
				sess, _ := runCodexParserTest(t, "oversized.jsonl", `{"type":"session_meta","payload":{"id":"oversized","cwd":"/workspace"}}`+"\n"+oversized+`{"type":"response_item","timestamp":"2026-01-01T00:00:01.123Z","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"run"}]}}`+"\n", false)
				evidence = sess.ExecutionEvidence
			case "pi":
				sess, _ := runPiParserTest(t, `{"type":"session","id":"oversized","cwd":"/workspace"}`+"\n"+oversized+`{"type":"message","id":"u1","timestamp":"2026-01-01T00:00:01.123Z","message":{"role":"user","content":[{"type":"text","text":"run"}]}}`+"\n")
				evidence = sess.ExecutionEvidence
			}
			require.Len(t, evidence, 1)
			require.Equal(t, "gap", evidence[0].Kind)
			if agent == "claude" {
				require.False(t, evidence[0].Start.IsZero())
			} else {
				require.True(t, evidence[0].Start.IsZero())
			}
			if agent == "pi" {
				require.True(t, evidence[0].End.IsZero())
			} else {
				require.False(t, evidence[0].End.IsZero())
			}
		})
	}
}

func TestCodexCellTerminalEvidence(t *testing.T) {
	_, messages := runCodexParserTest(t, "cell.jsonl", `{"type":"session_meta","payload":{"id":"cell","cwd":"/workspace"}}
{"timestamp":"2026-01-01T00:00:00.123Z","type":"response_item","payload":{"type":"custom_tool_call","name":"exec","call_id":"script","input":"await tools.exec_command({cmd: 'true'});"}}
{"timestamp":"2026-01-01T00:00:01.123Z","type":"response_item","payload":{"type":"custom_tool_call_output","call_id":"script","output":"Script running with cell ID fixture-cell"}}
{"timestamp":"2026-01-01T00:00:02.123Z","type":"response_item","payload":{"type":"function_call","name":"wait","call_id":"poll","arguments":"{\"cell_id\":\"fixture-cell\"}"}}
{"timestamp":"2026-01-01T00:00:03.123Z","type":"response_item","payload":{"type":"function_call_output","call_id":"poll","output":"Script completed"}}`, false)
	require.Len(t, messages, 2)
	require.Len(t, messages[0].ToolCalls[0].ResultEvents, 1)
	require.Equal(t, "cell:fixture-cell", messages[0].ToolCalls[0].ResultEvents[0].ProcessID)
	require.False(t, messages[0].ToolCalls[0].ResultEvents[0].Terminal)
	require.Len(t, messages[1].ToolCalls[0].ResultEvents, 1)
	require.True(t, messages[1].ToolCalls[0].ResultEvents[0].Terminal)
}

func TestClaudeContinuationExecutionEvidence(t *testing.T) {
	root := t.TempDir()
	project := filepath.Join(root, "project")
	first := writeSubagentTranscript(t, project, subagentParentOne, "first", "first reply", "2026-08-05T03:40:00Z", "2026-08-05T03:41:00Z")
	second := writeSubagentTranscript(t, project, subagentParentTwo, "second", "second reply", "2026-08-05T03:42:00Z", "2026-08-05T03:43:00Z")
	data, err := os.ReadFile(first)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(first, append(data, []byte("{bad}\n")...), 0o600))
	for _, path := range []string{first, second} {
		joined := parseSubagentTranscript(t, root, path)
		require.Equal(t, 1, joined.Session.MalformedLines)
		require.Len(t, joined.Session.ExecutionEvidence, 1)
		require.Equal(t, "gap", joined.Session.ExecutionEvidence[0].Kind)
	}
}

func TestPiFamilyPartialTailCompletedAppend(t *testing.T) {
	for _, agent := range []AgentType{AgentPi, AgentOMP} {
		t.Run(string(agent), func(t *testing.T) {
			root := t.TempDir()
			path := filepath.Join(root, "session.jsonl")
			prefix := `{"type":"session","id":"tail","cwd":"/workspace"}` + "\n" + `{"type":"message","id":"first","timestamp":"2026-01-01T00:00:00.123Z","message":{"role":"user","content":[{"type":"text","text":"first"}]}}` + "\n"
			last := `{"type":"message","id":"last","parentId":"first","timestamp":"2026-01-01T00:00:02.123Z","message":{"role":"user","content":[{"type":"text","text":"last"}]}}` + "\n"
			split := len(last) / 2
			require.NoError(t, os.WriteFile(path, []byte(prefix+last[:split]), 0o600))
			provider, ok := NewProvider(agent, ProviderConfig{Roots: []string{root}, Machine: "local"})
			require.True(t, ok)
			parse := func() *ParsedSession {
				outcome, err := provider.Parse(t.Context(), ParseRequest{Source: SourceRef{Provider: agent, Key: path, DisplayPath: path, FingerprintKey: path, Opaque: JSONLSource{Root: root, Path: path}}, Machine: "local"})
				require.NoError(t, err)
				require.Len(t, outcome.Results, 1)
				return &outcome.Results[0].Result.Session
			}
			partial := parse()
			require.Len(t, partial.ExecutionEvidence, 1)
			require.Equal(t, "gap", partial.ExecutionEvidence[0].Kind)
			require.False(t, partial.ExecutionEvidence[0].Start.IsZero())
			require.True(t, partial.ExecutionEvidence[0].End.IsZero())
			f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
			require.NoError(t, err)
			_, err = f.WriteString(last[split:])
			closeErr := f.Close()
			require.NoError(t, err)
			require.NoError(t, closeErr)
			completed := parse()
			require.Empty(t, completed.ExecutionEvidence)
			require.Equal(t, 2, completed.MessageCount)
		})
	}
}
