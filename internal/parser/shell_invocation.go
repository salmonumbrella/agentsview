package parser

import (
	"strings"

	"mvdan.cc/sh/v3/syntax"
)

// DirectInvocation recognizes a single foreground executable. A foreground
// wrapper can have a terminal result without directly invoking name.
func DirectInvocation(input, name string) bool {
	commands, ok := ShellInputCommands(input)
	if !ok || len(commands) != 1 || DetachedCommand(input) {
		return false
	}
	file, err := syntax.NewParser().Parse(strings.NewReader(commands[0]), "")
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
	words, literal := shellWords(call.Args)
	return len(words) > 0 && literal[0] && words[0] == name
}
