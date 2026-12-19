package sync

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/testjsonl"
)

func TestCodexIntervalEverySplit(t *testing.T) {
	const uuid = "019f0000-0000-7000-8000-000000000088"
	for _, sequence := range []string{"ccrrcr", "crcrr", "cryr", "cwcr", "cwpt", "cgcr", "ehqs", "cr" + strings.Repeat("z", 9) + "rr"} {
		lines := []string{testjsonl.CodexSessionMetaJSON(uuid, "/workspace/project", "user", "2026-11-01T10:00:00Z")}
		for i, kind := range sequence {
			if kind == 'g' {
				lines = append(lines, "{bad}")
				continue
			}
			payload := map[string]any{"type": "function_call", "name": "exec_command", "call_id": "x", "arguments": "{}"}
			if kind == 'y' {
				payload["call_id"] = "y"
			}
			if kind == 'z' {
				payload["call_id"] = strconv.Itoa(i)
			}
			if kind == 'r' {
				payload = map[string]any{"type": "function_call_output", "call_id": "x", "output": "Process exited with code 0\n" + strconv.Itoa(i)}
			}
			if kind == 'w' {
				payload = map[string]any{"type": "function_call_output", "call_id": "x", "output": "Process running with session ID 7"}
			}
			if kind == 'p' {
				payload = map[string]any{"type": "function_call", "name": "write_stdin", "call_id": "poll", "arguments": `{"session_id":7}`}
			}
			if kind == 't' {
				payload = map[string]any{"type": "function_call_output", "call_id": "poll", "output": "Process exited with code 0"}
			}
			if kind == 'e' {
				payload = map[string]any{"type": "custom_tool_call", "name": "exec", "call_id": "x", "input": "await tools.exec_command({cmd:'true'});"}
			}
			if kind == 'h' {
				payload = map[string]any{"type": "custom_tool_call_output", "call_id": "x", "output": "Script running with cell ID cell-a"}
			}
			if kind == 'q' {
				payload = map[string]any{"type": "function_call", "name": "wait", "call_id": "poll", "arguments": `{"cell_id":"cell-a"}`}
			}
			if kind == 's' {
				payload = map[string]any{"type": "function_call_output", "call_id": "poll", "output": "Script completed"}
			}
			lines = append(lines, fidelityLine(t, map[string]any{"type": "response_item", "timestamp": fmt.Sprintf("2026-11-01T10:00:%02d.123Z", i), "payload": payload}))
		}
		full := syncFidelityRollout(t, uuid, testjsonl.JoinJSONL(lines...))
		wantSession, err := full.GetSessionFull(t.Context(), "codex:"+uuid)
		require.NoError(t, err)
		want, err := full.GetAllMessages(t.Context(), "codex:"+uuid)
		require.NoError(t, err)
		for split := 1; split < len(lines); split++ {
			for _, threshold := range []int64{1, 1 << 30} {
				t.Run(sequence+"/"+strconv.Itoa(split)+"/"+strconv.FormatInt(threshold, 10), func(t *testing.T) {
					root := t.TempDir()
					path := filepath.Join(root, "rollout-2026-11-01T10-00-00-"+uuid+".jsonl")
					require.NoError(t, os.WriteFile(path, []byte(testjsonl.JoinJSONL(lines[:split]...)), 0o600))
					database := openTestDB(t)
					engine := NewEngine(t.Context(), database, EngineConfig{Machine: "local", Ephemeral: true, AgentDirs: map[parser.AgentType][]string{parser.AgentCodex: {root}}, StagedCodexParseMinBytes: threshold, DisableFilesystemProjectDiscovery: true})
					t.Cleanup(engine.Close)
					require.Equal(t, 1, engine.SyncAll(t.Context(), nil).Synced)
					appendFile(t, path, testjsonl.JoinJSONL(lines[split:]...))
					require.NoError(t, engine.SyncPathsContext(t.Context(), []string{path}))
					got, err := database.GetAllMessages(t.Context(), "codex:"+uuid)
					require.NoError(t, err)
					gotSession, err := database.GetSessionFull(t.Context(), "codex:"+uuid)
					require.NoError(t, err)
					require.Equal(t, wantSession.ExecutionEvidenceJSON, gotSession.ExecutionEvidenceJSON)
					require.Len(t, got, len(want))
					for i := range want {
						require.Equal(t, want[i].ToolCalls, got[i].ToolCalls)
					}
				})
			}
		}
	}
}
