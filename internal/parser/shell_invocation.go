package parser

import (
	"strings"

	"mvdan.cc/sh/v3/syntax"
)

// DirectInvocation recognizes a single foreground executable, including the
// fixed-role wrappers already understood by command-link extraction.
func DirectInvocation(input, name string) bool {
	commands, ok := ShellInputCommands(input)
	if !ok || len(commands) != 1 || DetachedCommand(input) {
		return false
	}
	return directInvocationCommand(commands[0], name, true)
}

func directInvocationCommand(command, name string, shell bool) bool {
	file, err := syntax.NewParser().Parse(strings.NewReader(command), "")
	if err != nil || len(file.Stmts) != 1 {
		return false
	}
	stmt := file.Stmts[0]
	if stmt.Background || stmt.Coprocess || stmt.Negated {
		return false
	}
	call, ok := stmt.Cmd.(*syntax.CallExpr)
	if !ok {
		return false
	}
	safe := true
	syntax.Walk(stmt, func(n syntax.Node) bool {
		switch n.(type) {
		case *syntax.CmdSubst, *syntax.ProcSubst:
			safe = false
			return false
		}
		return true
	})
	if !safe {
		return false
	}
	args := unwrapPRCommand(call.Args, nil)
	if shell {
		if inner, ok := shellCommand(args); ok {
			return directInvocationCommand(inner, name, false)
		}
	}
	words, literal := shellWords(args)
	return len(words) > 0 && literal[0] && words[0] == name
}
