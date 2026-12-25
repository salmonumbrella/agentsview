// ABOUTME: Recognizes lone shell calls that show another terminal's screen or
// ABOUTME: wait for a helper, which health signals judge differently.
package parser

import (
	"encoding/json/jsontext"
	"path"
	"slices"
	"strings"

	"mvdan.cc/sh/v3/syntax"
)

// ReadsTerminal reports whether a shell call is one hc read or tmux
// capture-pane -p, optionally piped into other commands.
func ReadsTerminal(input string) bool {
	return runsOnly(input, isTerminalRead)
}

// WaitsForHelper reports whether a shell call is one hc wait, optionally
// piped into other commands. Asking for its help waits for nothing. A
// code-mode script counts only when the wait is its one tool call.
func WaitsForHelper(input string) bool {
	wait := func(words []string) bool {
		return isHC(words, "wait") && !slices.Contains(words, "--help") && !slices.Contains(words, "-h")
	}
	// ShellInputCommands keeps only a script's literal commands, which can
	// leave out other work the script does.
	calls := CodeModeCalls(input)
	if !jsontext.Value(input).IsValid() && (len(calls) > 0 || CodeModeToolCallRE.MatchString(input)) {
		return len(calls) == 1 && calls[0].Tool == "exec_command" && scriptRunsOnly(calls[0].Fields["cmd"], wait)
	}
	return runsOnly(input, wait)
}

// runsOnly reports whether a shell call runs one command that match accepts.
func runsOnly(input string, match func(words []string) bool) bool {
	commands, ok := ShellInputCommands(input)
	return ok && len(commands) == 1 && scriptRunsOnly(commands[0], match)
}

func scriptRunsOnly(script string, match func([]string) bool) bool {
	file, err := syntax.NewParser().Parse(strings.NewReader(script), "")
	if err != nil || len(file.Stmts) != 1 || hasSubstitution(file) {
		return false
	}
	stmt := file.Stmts[0]
	for pipe, ok := stmt.Cmd.(*syntax.BinaryCmd); ok && (pipe.Op == syntax.Pipe || pipe.Op == syntax.PipeAll); pipe, ok = stmt.Cmd.(*syntax.BinaryCmd) {
		stmt = pipe.X
	}
	call, ok := stmt.Cmd.(*syntax.CallExpr)
	if !ok {
		return false
	}
	args := unwrapPRCommand(call.Args, nil)
	if inner, ok := shellCommand(args); ok {
		return scriptRunsOnly(inner, match)
	}
	words, literal := shellWords(args)
	for i, arg := range args {
		// Keep a flag such as -t readable when a variable is joined to it.
		if !literal[i] {
			words[i] = strings.TrimPrefix(script[arg.Pos().Offset():arg.End().Offset()], "\"")
		}
	}
	return match(words)
}

// isHC matches one hc subcommand, with or without --json before it.
func isHC(words []string, subcommand string) bool {
	if len(words) < 2 || path.Base(words[0]) != "hc" {
		return false
	}
	args := words[1:]
	return args[0] == subcommand || len(args) > 1 && args[0] == "--json" && args[1] == subcommand
}

// hasSubstitution reports whether a script also runs commands through a
// command or process substitution.
func hasSubstitution(file *syntax.File) bool {
	found := false
	syntax.Walk(file, func(node syntax.Node) bool {
		switch node.(type) {
		case *syntax.CmdSubst, *syntax.ProcSubst:
			found = true
		}
		return !found
	})
	return found
}

// isTerminalRead matches one command's words. capture-pane prints the screen
// only with -p, and its -b, -E, -S and -t take a value.
func isTerminalRead(words []string) bool {
	if len(words) < 2 {
		return false
	}
	args := words[1:]
	switch path.Base(words[0]) {
	case "hc":
		return isHC(words, "read")
	case "tmux":
		// tmux starts another command at an argument ending in ";".
		if slices.ContainsFunc(args, func(arg string) bool { return strings.HasSuffix(arg, ";") }) {
			return false
		}
		for len(args) > 1 && strings.HasPrefix(args[0], "-") {
			if len(args[0]) == 2 && strings.ContainsAny(args[0], "cfLST") {
				args = args[1:]
			}
			args = args[1:]
		}
		if len(args) == 0 || args[0] != "capture-pane" && args[0] != "capturep" {
			return false
		}
		for i := 1; i < len(args) && strings.HasPrefix(args[i], "-"); i++ {
			switch at := strings.IndexAny(args[i], "pbESt"); {
			case at > 0 && args[i][at] == 'p':
				return true
			case at > 0 && at == len(args[i])-1:
				i++
			}
		}
	}
	return false
}
