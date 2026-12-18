package parser

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"io"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"mvdan.cc/sh/v3/syntax"
)

var (
	shellRunningRE  = regexp.MustCompile(`(?m)^Process running with session ID ([0-9]+)\r?$`)
	shellCellRE     = regexp.MustCompile(`(?m)^Script running with cell ID (\S+)\r?$`)
	shellPollRE     = regexp.MustCompile(`\btools\.write_stdin\s*\(\s*\{[^{}]*["']?session_id["']?\s*:\s*([0-9]+)`)
	shellTerminalRE = regexp.MustCompile(`(?m)^(Process exited with code -?[0-9]+|Script completed)(\r?$|\n)`)
)

const (
	ExecutionShell = "shell"
	ExecutionCode  = "code"
)

// ExecutionMode identifies calls capable of executing shell or arbitrary code.
func ExecutionMode(toolName, category, input string) string {
	switch toolName {
	case "exec", "eval", "execute_code":
		return ExecutionCode
	case "wait":
		if strings.Contains(input, "cell_id") {
			return ExecutionCode
		}
	}
	if category == "Bash" {
		return ExecutionShell
	}
	return ""
}

// ResultProcessID returns a single recorded running process, never a guess.
func ResultProcessID(content, structuralID string) string {
	_, ids := ShellOutputs(content)
	if structuralID != "" {
		ids = append(ids, structuralID)
	}
	ids = slices.Compact(ids)
	if len(ids) == 1 {
		return ids[0]
	}
	return ""
}

// ResultTerminal recognizes explicit Codex completion evidence.
func ResultTerminal(content string) bool {
	outputs, running := ShellOutputs(content)
	if len(running) != 0 {
		return false
	}
	terminal := false
	for _, output := range outputs {
		if shellRunningRE.MatchString(output.Text) || shellCellRE.MatchString(output.Text) {
			return false
		}
		terminal = terminal || shellTerminalRE.MatchString(output.Text)
	}
	return terminal
}

// ShellOutput keeps an explicitly identified result separate from other results.
type ShellOutput struct {
	Text, Process string
}

// ShellOutputs decodes shell results and all their running process or cell IDs.
func ShellOutputs(result string) ([]ShellOutput, []string) {
	var payload struct {
		Output      *string        `json:"output"`
		OutputDelta *string        `json:"output_delta"`
		SessionID   jsontext.Value `json:"session_id"`
	}
	if json.Unmarshal([]byte(result), &payload) == nil {
		output := payload.Output
		if output == nil {
			output = payload.OutputDelta
		}
		if output != nil {
			var running []string
			process := ""
			if err := json.Unmarshal(payload.SessionID, &process); err != nil {
				var id int64
				if json.Unmarshal(payload.SessionID, &id) == nil && id != 0 {
					process = strconv.FormatInt(id, 10)
				}
			}
			if process != "" {
				running = append(running, process)
			}
			return []ShellOutput{{Text: *output, Process: process}}, running
		}
	}
	var blocks []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if json.Unmarshal([]byte(result), &blocks) == nil && len(blocks) > 0 && blocks[0].Type == "input_text" {
		var outputs []ShellOutput
		var running []string
		for _, block := range blocks {
			output, processes := ShellOutputs(block.Text)
			outputs = append(outputs, output...)
			running = append(running, processes...)
		}
		return outputs, running
	}
	var running []string
	for _, match := range shellRunningRE.FindAllStringSubmatch(result, -1) {
		running = append(running, match[1])
	}
	for _, match := range shellCellRE.FindAllStringSubmatch(result, -1) {
		running = append(running, "cell:"+match[1])
	}
	process := ""
	if len(running) == 1 {
		process = running[0]
	}
	return []ShellOutput{{Text: result, Process: process}}, running
}

func ShellPollIDs(tool, input string) []string {
	var args struct {
		SessionID int64  `json:"session_id"`
		CellID    string `json:"cell_id"`
	}
	switch tool {
	case "write_stdin", "wait":
		if json.Unmarshal([]byte(input), &args) == nil {
			if tool == "wait" && args.CellID != "" {
				return []string{"cell:" + args.CellID}
			}
			if tool == "write_stdin" && args.SessionID != 0 {
				return []string{strconv.FormatInt(args.SessionID, 10)}
			}
		}
	case "exec":
		var ids []string
		for _, match := range shellPollRE.FindAllStringSubmatch(input, -1) {
			if !slices.Contains(ids, match[1]) {
				ids = append(ids, match[1])
			}
		}
		return ids
	}
	return nil
}

// DetachedCommand reports explicit shell background execution.
func DetachedCommand(input string) bool {
	var args struct {
		RunInBackground bool `json:"run_in_background"`
	}
	if json.Unmarshal([]byte(input), &args) == nil && args.RunInBackground {
		return true
	}
	commands, _ := ShellInputCommands(input)
	for _, command := range commands {
		file, err := syntax.NewParser().Parse(strings.NewReader(command), "")
		if err != nil {
			continue
		}
		detached := false
		syntax.Walk(file, func(node syntax.Node) bool {
			switch n := node.(type) {
			case *syntax.Stmt:
				detached = detached || n.Background
			case *syntax.CallExpr:
				if len(n.Args) > 0 {
					switch n.Args[0].Lit() {
					case "nohup", "setsid", "disown":
						detached = true
					}
				}
			}
			return !detached
		})
		if detached {
			return true
		}
	}
	return false
}

// ExecutionEvidence retains lost transcript ranges and execution-only retry calls.
type ExecutionEvidence struct {
	Kind   string    `json:"kind"`
	Start  time.Time `json:"start,omitzero"`
	End    time.Time `json:"end,omitzero"`
	Mode   string    `json:"mode,omitempty"`
	Model  string    `json:"model,omitempty"`
	Reason string    `json:"reason,omitempty"`
}

func executionGap(count int, reason string) []ExecutionEvidence {
	if count == 0 {
		return nil
	}
	return []ExecutionEvidence{{Kind: "gap", Reason: reason}}
}

// readExecutionTail uses the existing Codex tail scanner's loss detection.
func readExecutionTail(ctx context.Context, path string, offset, limit int64, fn func(string)) (int64, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	var source io.Reader
	if limit > 0 {
		source = io.NewSectionReader(file, offset, max(limit-offset, 0))
	} else {
		if _, err = file.Seek(offset, io.SeekStart); err != nil {
			return 0, err
		}
		source = file
	}
	consumed, err := readCodexJSONLReaderContext(ctx, source, fn)
	return consumed, err
}
