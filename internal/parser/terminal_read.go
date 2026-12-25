// ABOUTME: Recognizes shell calls that show another terminal's screen, whose
// ABOUTME: output can hold errors that the call itself did not hit.
package parser

import (
	"path"
	"slices"
	"strings"

	"mvdan.cc/sh/v3/syntax"
)

// ReadsTerminal reports whether a shell call's script runs hc read or
// tmux capture-pane.
func ReadsTerminal(input string) bool {
	commands, ok := ShellInputCommands(input)
	return ok && slices.ContainsFunc(commands, func(command string) bool {
		return scriptReadsTerminal(command, 0)
	})
}

func scriptReadsTerminal(script string, depth int) bool {
	file, err := syntax.NewParser().Parse(strings.NewReader(script), "")
	if err != nil || depth > 8 {
		return false
	}
	found := false
	syntax.Walk(file, func(node syntax.Node) bool {
		if _, ok := node.(*syntax.FuncDecl); ok {
			return false
		}
		if call, ok := node.(*syntax.CallExpr); ok && !found {
			args := unwrapPRCommand(call.Args, nil)
			if inner, ok := shellCommand(args); ok {
				found = scriptReadsTerminal(inner, depth+1)
			} else {
				words, _ := shellWords(args)
				found = isTerminalRead(words)
			}
		}
		return !found
	})
	return found
}

// isTerminalRead matches one command's words, skipping the options hc and
// tmux accept before a subcommand.
func isTerminalRead(words []string) bool {
	if len(words) < 2 {
		return false
	}
	args := words[1:]
	switch path.Base(words[0]) {
	case "hc":
		if args[0] == "--json" {
			args = args[1:]
		}
		return len(args) > 0 && args[0] == "read"
	case "tmux":
		for len(args) > 1 && strings.HasPrefix(args[0], "-") {
			switch args[0] {
			case "-c", "-f", "-L", "-S", "-T":
				args = args[2:]
			default:
				args = args[1:]
			}
		}
		return len(args) > 0 && (args[0] == "capture-pane" || args[0] == "capturep")
	}
	return false
}
