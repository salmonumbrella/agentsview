// ABOUTME: Recognizes shell calls that show another terminal's screen, whose
// ABOUTME: output can hold errors that the call itself did not hit.
package parser

import (
	"path"
	"slices"
	"strings"

	"mvdan.cc/sh/v3/syntax"
)

// ReadsTerminal reports whether a shell call is one hc read or tmux
// capture-pane -p, optionally piped into other commands.
func ReadsTerminal(input string) bool {
	commands, ok := ShellInputCommands(input)
	return ok && len(commands) == 1 && scriptReadsTerminal(commands[0])
}

func scriptReadsTerminal(script string) bool {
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
		return scriptReadsTerminal(inner)
	}
	words, literal := shellWords(args)
	for i, arg := range args {
		// Keep a flag such as -t readable when a variable is joined to it.
		if !literal[i] {
			words[i] = strings.TrimPrefix(script[arg.Pos().Offset():arg.End().Offset()], "\"")
		}
	}
	return isTerminalRead(words)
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
		return args[0] == "read" || len(args) > 1 && args[0] == "--json" && args[1] == "read"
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
