// ABOUTME: Reads the text a shell call sent to another agent with herdr's
// ABOUTME: hc send, without running any of the call.
package parser

import (
	"encoding/json/jsontext"
	"path"
	"regexp"
	"slices"
	"strings"

	"mvdan.cc/sh/v3/expand"
	"mvdan.cc/sh/v3/syntax"
)

// HerdrSentTexts returns the text of every hc send command in a shell call's
// input. A command counts only when its text can be read without running the
// script.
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
		if text, ok := herdrSendText(args); ok {
			texts = append(texts, text)
		}
	})
	return texts
}

// hcValueOption matches the --if and --timeout values hc parses. It rejects
// any other value before typing anything.
var hcValueOption = regexp.MustCompile(`^--(if=(idle|working)|timeout=\+?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?)$`)

// herdrSendText reads one command as hc send, which takes exactly a terminal
// and a text. See the options of SendParams in
// https://github.com/herdrdev/herdr-core/blob/b7a5ad18f4c96ed49d1242d7aa43dc07abfde70e/crates/herdr-core/src/api/types.rs
func herdrSendText(args []*syntax.Word) (string, bool) {
	words, literal := shellWords(args)
	// Lit refuses quotes inside hc and send, which the substring filters on
	// stored input would not see through.
	if len(words) == 0 || path.Base(args[0].Lit()) != "hc" {
		return "", false
	}
	i := 1
	// --json is the only flag hc accepts before a command.
	for i < len(words) && words[i] == "--json" {
		i++
	}
	if i >= len(words) || args[i].Lit() != "send" {
		return "", false
	}
	var positional []*syntax.Word
	options := true
	for i++; i < len(words); i++ {
		word := words[i]
		if !options || !literal[i] || len(word) < 2 || word[0] != '-' {
			positional = append(positional, args[i])
			continue
		}
		flag, value, attached := strings.Cut(word, "=")
		switch {
		case word == "--":
			options = false
		case flag == "--if" || flag == "--timeout":
			fixed := true
			if !attached {
				i++
				if i == len(words) {
					return "", false
				}
				value, fixed = words[i], literal[i]
			}
			// A value only the shell knows may well be valid.
			if fixed && !hcValueOption.MatchString(flag+"="+value) {
				return "", false
			}
		case slices.Contains([]string{"--force", "--wait", "--json"}, word):
		default:
			// hc rejects other flags, so nothing was sent.
			return "", false
		}
	}
	if len(positional) != 2 {
		return "", false
	}
	if text, ok := unquotedWord(positional[1]); ok {
		return text, true
	}
	return catHeredoc(positional[1])
}

// unquotedWord returns a literal word as the shell passes it on, with quotes
// and escapes removed.
func unquotedWord(word *syntax.Word) (string, bool) {
	if _, ok := shellLiteral(word.Parts); !ok {
		return "", false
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
