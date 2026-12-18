package ingest_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/ingest"
	"go.kenn.io/agentsview/internal/parser"
)

func TestReviewParserShellStates(t *testing.T) {
	for _, agent := range []parser.AgentType{parser.AgentClaude, parser.AgentPi, parser.AgentOMP, parser.AgentCodex} {
		for _, command := range []string{`{"command":"true"}`, `{"command":"printf shell"}`, `{"command":"sleep 1 &"}`, `{"command":"nohup sleep 1"}`, `{"command":"setsid sleep 1"}`, `{"command":"sleep 1; disown"}`, `{"command":"true","run_in_background":true}`, `{"command":"true","async":true}`} {
			for _, fraction := range []string{"123", "000"} {
				t.Run(string(agent)+command+fraction, func(t *testing.T) {
					root := t.TempDir()
					path := filepath.Join(root, "session.jsonl")
					start := "2026-01-01T00:00:00." + fraction + "Z"
					end := "2026-01-01T00:00:01." + fraction + "Z"
					var raw string
					switch string(agent) {
					case string(parser.AgentClaude):
						raw = fmt.Sprintf(`{"type":"assistant","uuid":"a","timestamp":%q,"message":{"content":[{"type":"tool_use","id":"x","name":"Bash","input":%s}]}}`+"\n"+`{"type":"user","uuid":"b","parentUuid":"a","timestamp":%q,"message":{"content":[{"type":"tool_result","tool_use_id":"x","content":"ok"}]}}`, start, command, end)
					case string(parser.AgentPi), string(parser.AgentOMP):
						raw = fmt.Sprintf(`{"type":"session","id":"review","cwd":"/workspace"}`+"\n"+`{"type":"message","id":"a","timestamp":%q,"message":{"role":"assistant","content":[{"type":"toolCall","id":"x","name":"bash","arguments":%s}]}}`+"\n"+`{"type":"message","id":"b","parentId":"a","timestamp":%q,"message":{"role":"toolResult","toolCallId":"x","content":[{"type":"text","text":"ok"}]}}`, start, command, end)
					case string(parser.AgentCodex):
						tool := "shell_command"
						if strings.Contains(command, "printf shell") {
							tool = "shell"
						}
						raw = fmt.Sprintf(`{"type":"session_meta","payload":{"id":"review","cwd":"/workspace"}}`+"\n"+`{"type":"response_item","timestamp":%q,"payload":{"type":"function_call","name":%q,"call_id":"x","arguments":%q}}`+"\n"+`{"type":"response_item","timestamp":%q,"payload":{"type":"function_call_output","call_id":"x","output":"Exit code: 0\nWall time: 1"}}`, start, tool, command, end)
					}
					if agent != parser.AgentCodex && strings.Contains(command, "printf shell") {
						raw = strings.ReplaceAll(raw, `"ok"`, `"Process running with session ID 7"`)
					}
					require.NoError(t, os.WriteFile(path, []byte(raw+"\n"), 0o600))
					provider, ok := parser.NewProvider(agent, parser.ProviderConfig{Roots: []string{root}, Machine: "local"})
					require.True(t, ok)
					var opaque any = parser.JSONLSource{Root: root, Path: path}
					if agent == parser.AgentClaude {
						opaque = parser.MaterializedFileSource{Path: path}
					}
					outcome, err := provider.Parse(t.Context(), parser.ParseRequest{Source: parser.SourceRef{Provider: agent, Key: path, DisplayPath: path, FingerprintKey: path, Opaque: opaque}, Machine: "local"})
					require.NoError(t, err)
					require.Len(t, outcome.Results, 1)
					candidate, err := ingest.PrepareCandidate(t.Context(), outcome.Results[0].Result, ingest.ContentOptions{})
					require.NoError(t, err)
					prepared, err := ingest.Finalize(t.Context(), candidate, ingest.ContentOptions{})
					require.NoError(t, err)
					database := dbtest.OpenTestDB(t)
					written, err := database.WriteSessionBatch([]db.SessionBatchWrite{{Session: prepared.Session, Messages: prepared.Messages}})
					require.NoError(t, err)
					require.Empty(t, written.Errors)
					stored, err := database.GetAllMessages(t.Context(), prepared.Session.ID)
					require.NoError(t, err)
					var calls []db.ToolCall
					for _, m := range stored {
						calls = append(calls, m.ToolCalls...)
					}
					states := db.ShellCallStates(calls)
					require.Len(t, states, 1)
					want := db.ShellBounded
					if parser.DetachedCommand(command) {
						want = db.ShellOpen
					}
					if fraction == "000" {
						want = db.ShellUnusable
						require.NotContains(t, calls[0].StartedAt, ".")
					}
					require.Equal(t, want, states[0].State)
					if parser.DetachedCommand(command) {
						require.False(t, calls[0].ResultEvents[0].Terminal)
					}
					require.True(t, strings.HasPrefix(calls[0].StartedAt, "2026-01-01"))
				})
			}
		}
	}
}

func TestReviewParsedOverlapPairing(t *testing.T) {
	for _, agent := range []parser.AgentType{parser.AgentClaude, parser.AgentPi, parser.AgentOMP} {
		t.Run(string(agent), func(t *testing.T) {
			root := t.TempDir()
			path := filepath.Join(root, "overlap.jsonl")
			var raw string
			if agent == parser.AgentClaude {
				raw = `{"type":"assistant","uuid":"a","timestamp":"2026-01-01T00:00:00.123Z","message":{"content":[{"type":"tool_use","id":"x","name":"Bash","input":{"command":"true"}}]}}
{"type":"assistant","uuid":"b","parentUuid":"a","timestamp":"2026-01-01T00:00:01.123Z","message":{"content":[{"type":"tool_use","id":"x","name":"Bash","input":{"command":"true"}}]}}
{"type":"user","uuid":"c","parentUuid":"b","timestamp":"2026-01-01T00:00:02.123Z","message":{"content":[{"type":"tool_result","tool_use_id":"x","content":"A"}]}}
{"type":"user","uuid":"d","parentUuid":"c","timestamp":"2026-01-01T00:00:03.123Z","message":{"content":[{"type":"tool_result","tool_use_id":"x","content":"B"}]}}
`
			} else {
				raw = `{"type":"session","id":"review","cwd":"/workspace"}
{"type":"message","id":"a","timestamp":"2026-01-01T00:00:00.123Z","message":{"role":"assistant","content":[{"type":"toolCall","id":"x","name":"bash","arguments":{"command":"true"}}]}}
{"type":"message","id":"b","parentId":"a","timestamp":"2026-01-01T00:00:01.123Z","message":{"role":"assistant","content":[{"type":"toolCall","id":"x","name":"bash","arguments":{"command":"true"}}]}}
{"type":"message","id":"c","parentId":"b","timestamp":"2026-01-01T00:00:02.123Z","message":{"role":"toolResult","toolCallId":"x","content":[{"type":"text","text":"A"}]}}
{"type":"message","id":"d","parentId":"c","timestamp":"2026-01-01T00:00:03.123Z","message":{"role":"toolResult","toolCallId":"x","content":[{"type":"text","text":"B"}]}}
`
			}
			require.NoError(t, os.WriteFile(path, []byte(raw), 0o600))
			provider, ok := parser.NewProvider(agent, parser.ProviderConfig{Roots: []string{root}, Machine: "local"})
			require.True(t, ok)
			var opaque any = parser.JSONLSource{Root: root, Path: path}
			if agent == parser.AgentClaude {
				opaque = parser.MaterializedFileSource{Path: path}
			}
			outcome, err := provider.Parse(t.Context(), parser.ParseRequest{Source: parser.SourceRef{Provider: agent, Key: path, DisplayPath: path, Opaque: opaque}, Machine: "local"})
			require.NoError(t, err)
			require.Len(t, outcome.Results, 1)
			messages, err := ingest.ConvertMessagesContext(t.Context(), "review", agent, outcome.Results[0].Result.Messages, nil)
			require.NoError(t, err)
			var output []string
			for _, m := range messages {
				for _, c := range m.ToolCalls {
					output = append(output, c.ResultContent)
				}
			}
			require.Equal(t, []string{"B", "A"}, output)
		})
	}
}
