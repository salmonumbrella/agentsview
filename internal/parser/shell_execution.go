package parser

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"io"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"
	"mvdan.cc/sh/v3/syntax"
)

var (
	shellRunningRE  = regexp.MustCompile(`(?m)^Process running with session ID ([0-9]+)\r?$`)
	shellCellRE     = regexp.MustCompile(`(?m)^Script running with cell ID (\S+)\r?$`)
	shellPollRE     = regexp.MustCompile(`\btools\.write_stdin\s*\(\s*\{[^{}]*["']?session_id["']?\s*:\s*([0-9]+)`)
	shellTerminalRE = regexp.MustCompile(`(?m)^(Process exited with code -?[0-9]+|Exit code: -?[0-9]+|Script completed)(\r?$|\n)`)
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

// ResultTerminal treats a result as complete unless its protocol says it is running.
func ResultTerminal(content string) bool {
	outputs, _ := ShellOutputs(content)
	for _, output := range outputs {
		if !output.terminal && output.running {
			return false
		}
	}
	return true
}

// ShellOutput keeps an explicitly identified result separate from other results.
type ShellOutput struct {
	Text, Process     string
	terminal, running bool
}

// ShellOutputs decodes shell results and all their running process or cell IDs.
func ShellOutputs(result string) ([]ShellOutput, []string) {
	var payload struct {
		Output      *string        `json:"output"`
		OutputDelta *string        `json:"output_delta"`
		SessionID   jsontext.Value `json:"session_id"`
		ExitCode    *int           `json:"exit_code"`
		Metadata    struct {
			ExitCode *int `json:"exit_code"`
		} `json:"metadata"`
	}
	if json.Unmarshal([]byte(result), &payload) == nil {
		output := payload.Output
		if output == nil {
			output = payload.OutputDelta
		}
		if output != nil {
			children, running := ShellOutputs(*output)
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
			explicitExit := payload.ExitCode != nil || payload.Metadata.ExitCode != nil
			childTerminal, childRunning := len(children) > 0, false
			for _, child := range children {
				childTerminal = childTerminal && child.terminal
				childRunning = childRunning || child.running
			}
			terminal := explicitExit || process == "" && childTerminal
			return []ShellOutput{{Text: *output, Process: process, terminal: terminal, running: !terminal && (process != "" || childRunning)}}, running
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
	header := result
	for _, separator := range []string{"\nOutput:", "\nFinal output:"} {
		if before, _, ok := strings.Cut(header, separator); ok {
			header = before
		}
	}
	var running []string
	for _, match := range shellRunningRE.FindAllStringSubmatch(header, -1) {
		running = append(running, match[1])
	}
	for _, match := range shellCellRE.FindAllStringSubmatch(header, -1) {
		running = append(running, "cell:"+match[1])
	}
	process := ""
	if len(running) == 1 {
		process = running[0]
	}
	terminal := shellTerminalRE.MatchString(header)
	return []ShellOutput{{Text: result, Process: process, terminal: terminal, running: !terminal && len(running) > 0}}, running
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

// DetachedCommand reports detached execution or shell syntax whose completion is unknown.
func DetachedCommand(input string) bool {
	var args struct {
		RunInBackground bool `json:"run_in_background"`
		Async           bool `json:"async"`
	}
	if json.Unmarshal([]byte(input), &args) == nil && (args.RunInBackground || args.Async) {
		return true
	}
	commands, _ := ShellInputCommands(input)
	for _, command := range commands {
		if detachedShell(command, 0) {
			return true
		}
	}
	return false
}

// Unknown syntax and wrapper options cannot establish command completion.
func detachedShell(command string, depth int) bool {
	if depth > 32 {
		return true
	}
	file, err := syntax.NewParser().Parse(strings.NewReader(command), "")
	if err != nil {
		return true
	}
	detached := false
	syntax.Walk(file, func(node syntax.Node) bool {
		switch n := node.(type) {
		case *syntax.Stmt:
			detached = detached || n.Background
		case *syntax.CallExpr:
			detached = detached || detachedShellArgs(n.Args, depth)
		}
		return !detached
	})
	return detached
}

func detachedShellArgs(words []*syntax.Word, depth int) bool {
	if len(words) == 0 {
		return false
	}
	name, ok := shellLiteral(words[0].Parts)
	if !ok || name == "" || depth > 32 {
		return true
	}
	name = path.Base(name)
	switch name {
	case "nohup", "setsid", "disown":
		return true
	case "bash", "sh", "zsh":
		if command, ok := shellCommand(words); ok {
			return detachedShell(command, depth+1)
		}
		// An explicit script runs in the foreground. Dynamic -c text is unknown.
		for _, arg := range words[1:] {
			value, ok := shellLiteral(arg.Parts)
			if !ok || value == "" || value == "-" {
				return true
			}
			if !strings.HasPrefix(value, "-") {
				return false
			}
			if strings.Contains(value, "c") {
				return true
			}
		}
		return true
	case "env", "timeout", "sudo", "nice", "time", "exec", "command":
		args := wrappedExecutionArgs(name, words[1:])
		return len(args) == 0 || detachedShellArgs(args, depth+1)
	default:
		return false
	}
}

// Stop option parsing at the wrapped program so its flags stay untouched.
func wrappedExecutionArgs(name string, args []*syntax.Word) []*syntax.Word {
	words, literal := shellWords(args)
	flags := pflag.NewFlagSet(name, pflag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flags.SetInterspersed(false)
	switch name {
	case "env":
		flags.BoolP("ignore-environment", "i", false, "")
		flags.StringP("unset", "u", "", "")
		flags.StringP("chdir", "C", "", "")
	case "timeout":
		flags.StringP("kill-after", "k", "", "")
		flags.StringP("signal", "s", "", "")
		flags.Bool("foreground", false, "")
		flags.Bool("preserve-status", false, "")
		flags.BoolP("verbose", "v", false, "")
	case "sudo":
		flags.BoolP("non-interactive", "n", false, "")
		flags.BoolP("preserve-env", "E", false, "")
		flags.BoolP("set-home", "H", false, "")
		flags.StringP("user", "u", "", "")
		flags.StringP("group", "g", "", "")
	case "nice":
		flags.StringP("adjustment", "n", "", "")
	case "exec":
		flags.StringP("argv0", "a", "", "")
		flags.BoolP("clear", "c", false, "")
		flags.BoolP("login", "l", false, "")
	case "time", "command":
		flags.BoolP("portable", "p", false, "")
	}
	if flags.Parse(words) != nil {
		return nil
	}
	i := len(words) - flags.NArg()
	if name == "timeout" {
		if i >= len(words) || !literal[i] || words[i] == "" {
			return nil
		}
		i++
	}
	if name == "env" || name == "sudo" {
		for i < len(words) && literal[i] && strings.Contains(words[i], "=") {
			i++
		}
	}
	return args[i:]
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

// executionGaps bounds lost records by their neighboring parsed timestamps.
type executionGaps struct {
	previous time.Time
	pending  bool
	evidence []ExecutionEvidence
}

func (g *executionGaps) lost() {
	if !g.pending {
		g.evidence = append(g.evidence, ExecutionEvidence{Kind: "gap", Start: g.previous, Reason: "skipped_record"})
		g.pending = true
	}
}

func (g *executionGaps) timestamp(ts time.Time) {
	if ts.IsZero() {
		return
	}
	if g.pending {
		gap := &g.evidence[len(g.evidence)-1]
		gap.End = ts
		if !gap.Start.IsZero() && ts.Before(gap.Start) {
			gap.Start = time.Time{}
			gap.End = time.Time{}
		}
		g.pending = false
	}
	g.previous = ts
}

// ForegroundExecution checks the original call even when its result arrives in a later append.
func ForegroundExecution(toolName, input string) bool {
	return toolName != "execute_code" && !DetachedCommand(input)
}

// markExecutionResults applies the result protocol before ingestion pairs occurrences.
func markExecutionResults(messages []ParsedMessage, terminalByDefault bool) {
	calls := make(map[string]ParsedToolCall)
	for i := range messages {
		for _, call := range messages[i].ToolCalls {
			calls[call.ToolUseID] = call
		}
		for j := range messages[i].ToolResults {
			result := &messages[i].ToolResults[j]
			call := calls[result.ToolUseID]
			// Claude and Pi-family content is command stdout, not the Codex runner protocol.
			result.Terminal = (terminalByDefault || result.Terminal) && ForegroundExecution(call.ToolName, call.InputJSON)
		}
	}
}
