// ABOUTME: Reads the text a shell call sent to another agent with herdr's
// ABOUTME: hc send, without running any of the call.
package parser

import (
	"encoding/json/jsontext"
	"path"
	"strings"

	"mvdan.cc/sh/v3/expand"
	"mvdan.cc/sh/v3/syntax"
)

// HerdrSentTexts returns what each hc send command in a shell call's input may
// have sent: every argument that can be read without running the script.
func HerdrSentTexts(input string) []string {
	var commands []string
	if !jsontext.Value(input).IsValid() && CodeModeToolCallRE.MatchString(input) {
		// ShellInputCommands would also take commands from untaken branches.
		commands = CodeModeCommands(input)
	} else if decoded, ok := ShellInputCommands(input); ok {
		commands = decoded
	}
	var texts []string
	walkShellCalls(commands, unquotedWord, func(args []*syntax.Word) {
		texts = append(texts, herdrSendText(args)...)
	})
	return texts
}

// herdrSendText returns the readable arguments of one hc send command. One of
// them is the text, and only an equal received message links, so options are
// not parsed.
func herdrSendText(args []*syntax.Word) []string {
	words, _ := shellWords(args)
	// Lit rejects quotes in hc and send. The filters that pick calls to read
	// look for the plain words, so they would miss a quoted spelling.
	if len(words) == 0 || path.Base(args[0].Lit()) != "hc" {
		return nil
	}
	i := 1
	// --json is the only flag hc accepts before a command.
	for i < len(words) && words[i] == "--json" {
		i++
	}
	if i >= len(words) || args[i].Lit() != "send" {
		return nil
	}
	var texts []string
	for _, arg := range args[i+1:] {
		text, ok := unquotedWord(arg)
		if !ok {
			text, ok = catHeredoc(arg)
		}
		if ok {
			texts = append(texts, text)
		}
	}
	return texts
}

// unquotedWord returns a literal word as the shell passes it on, with quotes
// and escapes removed.
func unquotedWord(word *syntax.Word) (string, bool) {
	for _, part := range word.Parts {
		// expand.Literal decodes $'...', which shellLiteral refuses.
		if quoted, ok := part.(*syntax.SglQuoted); ok && quoted.Dollar {
			continue
		}
		if _, ok := shellLiteral([]syntax.WordPart{part}); !ok {
			return "", false
		}
	}
	value, err := expand.Literal(nil, word)
	return value, err == nil
}

// catHeredoc reads "$(cat <<'EOF' ... EOF)", the usual way to pass several
// lines. The quoted delimiter keeps the shell from changing them.
func catHeredoc(word *syntax.Word) (string, bool) {
	if len(word.Parts) != 1 {
		return "", false
	}
	quoted, ok := word.Parts[0].(*syntax.DblQuoted)
	if !ok || quoted.Dollar || len(quoted.Parts) != 1 {
		return "", false
	}
	substitution, ok := quoted.Parts[0].(*syntax.CmdSubst)
	if !ok || len(substitution.Stmts) != 1 {
		return "", false
	}
	statement := substitution.Stmts[0]
	call, ok := statement.Cmd.(*syntax.CallExpr)
	if !ok || len(call.Assigns) != 0 || len(call.Args) != 1 || call.Args[0].Lit() != "cat" || len(statement.Redirs) != 1 {
		return "", false
	}
	redirect := statement.Redirs[0]
	// An unquoted delimiter is a bare literal with no backslash.
	delimiter := redirect.Word.Lit()
	if redirect.Op != syntax.Hdoc || redirect.Hdoc == nil || delimiter != "" && !strings.Contains(delimiter, `\`) {
		return "", false
	}
	// Command substitution drops the trailing newlines.
	return strings.TrimRight(redirect.Hdoc.Lit(), "\n"), true
}
