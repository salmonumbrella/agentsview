package parser

import (
	"strings"

	"mvdan.cc/sh/v3/syntax"
)

// DirectInvocation recognizes a single foreground executable. A foreground
// wrapper can have a terminal result without directly invoking name.
func DirectInvocation(input, name string) bool {
	var args shellInput
	commands, ok := args.commands(input)
	if !ok || len(commands) != 1 || args.RunInBackground || args.Async {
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
	if !ok || len(call.Args) == 0 {
		return false
	}
	executable, literal := shellLiteral(call.Args[0].Parts)
	if !literal || executable != name {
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
	return safe
}
