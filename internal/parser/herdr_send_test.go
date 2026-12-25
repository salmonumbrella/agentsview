package parser

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestHerdrSentTexts(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, input string
		want        []string
	}{
		{"double quotes", `hc send t7 "Count every osprey nest"`, []string{"Count every osprey nest"}},
		{"single quotes keep backslashes", `hc send t7 'a\nb "c" $d'`, []string{`a\nb "c" $d`}},
		{"escapes in double quotes", `hc send t7 "say \"hi\" for \$5 in C:\new"`, []string{`say "hi" for $5 in C:\new`}},
		{"escapes outside quotes", `hc send t7 two\ words`, []string{"two words"}},
		{"joined quoting", `hc send t7 'it'\''s done'`, []string{"it's done"}},
		{"line break in quotes", "hc send t7 \"one\ntwo \"", []string{"one\ntwo "}},
		{"flags anywhere", `hc --json send --force t7 --if idle "go" --wait --timeout 30 --json`, []string{"go"}},
		{"attached flag values", `hc send --if=idle --timeout=30 t7 go`, []string{"go"}},
		{"other accepted values", `hc send --if working --timeout 1.5e2 t7 go`, []string{"go"}},
		{"variable status", `hc send --if "$status" t7 go`, []string{"go"}},
		{"text after --", `hc send -- t7 "--force"`, []string{"--force"}},
		{"path to hc", `/usr/local/bin/hc send t7 go`, []string{"go"}},
		{"variable terminal", `hc send "$lead" go`, []string{"go"}},
		{"after other commands", `cargo test && hc send t3 "done"`, []string{"done"}},
		{"inside a substitution", `out=$(hc send t3 done)`, []string{"done"}},
		{"wrappers", `HC=1 env A=b timeout 30 hc send t7 go`, []string{"go"}},
		{"two sends", `hc send t2 one; hc send t7 two`, []string{"one", "two"}},
		{"loop", `for t in t2 t7; do hc send $t "status?"; done`, []string{"status?"}},
		{"sh -c", `bash -lc "hc send t7 \"go now\""`, []string{"go now"}},
		{"argv list", `{"command":["bash","-lc","hc send t7 'it'\\''s done'"]}`, []string{"it's done"}},
		{"argv without a shell", `{"command":["hc","send","t7","cost $5"]}`, []string{"cost $5"}},
		{"command field", `{"command":"hc send t7 go","description":"Report"}`, []string{"go"}},
		{"cmd field", `{"cmd":"hc send t7 go","workdir":"/work"}`, []string{"go"}},
		{"code-mode script", `const r = await tools.exec_command({cmd: "hc send t7 'go'"}); text(r.output)`, []string{"go"}},
		{"cat heredoc", "hc send t7 \"$(cat <<'EOF'\nReview:\n  $HOME \"as is\" \\n\n\nEOF\n)\"", []string{"Review:\n  $HOME \"as is\" \\n"}},
		{"cat heredoc with an escaped delimiter", "hc send t7 \"$(cat <<\\EOF\n$x\nEOF\n)\"", []string{"$x"}},

		{"variable text", `hc send t7 "$report"`, nil},
		{"variable in text", `hc send t7 "done in $dir"`, nil},
		{"command substitution", `hc send t7 "$(date)"`, nil},
		{"backticks", "hc send t7 \"`date`\"", nil},
		{"ANSI-C quoting", `hc send t7 $'a\nb'`, nil},
		{"expanding heredoc", "hc send t7 \"$(cat <<EOF\n$HOME\nEOF\n)\"", nil},
		{"heredoc with a filter", "hc send t7 \"$(cat <<'EOF' | head -1\nx\nEOF\n)\"", nil},
		{"unquoted substitution", "hc send t7 $(cat <<'EOF'\nx y\nEOF\n)", nil},
		{"extra argument", `hc send t7 two words`, nil},
		{"missing text", `hc send t7`, nil},
		{"unknown flag", `hc send --help t7 go`, nil},
		{"rejected status", `hc send t7 go --if done`, nil},
		{"rejected attached status", `hc send --if=Idle t7 go`, nil},
		{"missing status", `hc send t7 go --if`, nil},
		{"rejected timeout", `hc send --timeout 30s t7 go`, nil},
		{"rejected attached timeout", `hc send --timeout=-1 t7 go`, nil},
		{"quotes inside send", `hc se'nd' t7 go`, nil},
		{"quotes inside hc", `h'c' send t7 go`, nil},
		{"other hc command", `hc read t7`, nil},
		{"other program", `echo hc send t7 go`, nil},
		{"function body", `notify() { hc send t7 go; }`, nil},
		{"unparsable shell", `hc send t7 "go`, nil},
		{"code-mode branch", `if (x) { await tools.exec_command({cmd: "hc send t7 go"}) }`, nil},
		{"code-mode built command", `await tools.exec_command({cmd: "hc send t7 " + name})`, nil},
		{"code-mode other tool", `await tools.web_search({query: "q"}); await tools.exec_command({cmd: "hc send t7 go"})`, nil},
	} {
		assert.Equal(t, tc.want, HerdrSentTexts(tc.input), tc.name)
	}
}

func TestHerdrPeerText(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, content, want string
		ok                  bool
	}{
		{"report", `<hc from="t7 review">Two bugs</hc>`, "Two bugs", true},
		{"text holding the closing tag", "\n<hc from=\"t7\"> Ends with </hc>\nand goes on. </hc>\n", " Ends with </hc>\nand goes on. ", true},
		{"launch task", `<hc from="t3" reach="hc send t3 when done or stuck">Review x.rs</hc>`, "", false},
		{"prompt quoting the tag", `What does <hc from="t7">done</hc> mean?`, "", false},
	} {
		text, ok := HerdrPeerText(tc.content)
		assert.Equal(t, tc.ok, ok, tc.name)
		assert.Equal(t, tc.want, text, tc.name)
	}
}
