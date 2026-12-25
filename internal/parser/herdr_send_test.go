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
		{"double quotes", `hc send t7 "Count every osprey nest"`, []string{"t7", "Count every osprey nest"}},
		{"single quotes keep backslashes", `hc send t7 'a\nb "c" $d'`, []string{"t7", `a\nb "c" $d`}},
		{"escapes in double quotes", `hc send t7 "say \"hi\" for \$5 in C:\new"`, []string{"t7", `say "hi" for $5 in C:\new`}},
		{"escapes outside quotes", `hc send t7 two\ words`, []string{"t7", "two words"}},
		{"joined quoting", `hc send t7 'it'\''s done'`, []string{"t7", "it's done"}},
		{"line break in quotes", "hc send t7 \"one\ntwo \"", []string{"t7", "one\ntwo "}},
		{"ANSI-C quoting", `hc send t7 $'a\nb'`, []string{"t7", "a\nb"}},
		{"flags anywhere", `hc --json send --force t7 --if idle "go" --json`, []string{"--force", "t7", "--if", "idle", "go", "--json"}},
		{"unreadable attached value", `hc send --if="$status" t7 go`, []string{"t7", "go"}},
		{"refused command still counts", `hc send t7 go --bogus`, []string{"t7", "go", "--bogus"}},
		{"path to hc", `/usr/local/bin/hc send t7 go`, []string{"t7", "go"}},
		{"variable terminal", `hc send "$lead" go`, []string{"go"}},
		{"after other commands", `cargo test && hc send t3 "done"`, []string{"t3", "done"}},
		{"inside a substitution", `out=$(hc send t3 done)`, []string{"t3", "done"}},
		{"wrappers", `HC=1 env A=b timeout 30 hc send t7 go`, []string{"t7", "go"}},
		{"two sends", `hc send t2 one; hc send t7 two`, []string{"t2", "one", "t7", "two"}},
		{"loop", `for t in t2 t7; do hc send $t "status?"; done`, []string{"status?"}},
		{"sh -c", `bash -lc "hc send t7 \"go now\""`, []string{"t7", "go now"}},
		{"argument of sh -c", `sh -c 'true' "$(hc send t7 go)"`, []string{"t7", "go"}},
		{"argv list", `{"command":["bash","-lc","hc send t7 'it'\\''s done'"]}`, []string{"t7", "it's done"}},
		{"argv without a shell", `{"command":["hc","send","t7","cost $5"]}`, []string{"t7", "cost $5"}},
		{"command field", `{"command":"hc send t7 go","description":"Report"}`, []string{"t7", "go"}},
		{"cmd field", `{"cmd":"hc send t7 go","workdir":"/work"}`, []string{"t7", "go"}},
		{"code-mode script", `const r = await tools.exec_command({cmd: "hc send t7 'go'"}); text(r.output)`, []string{"t7", "go"}},
		{"cat heredoc", "hc send t7 \"$(cat <<'EOF'\nReview:\n  $HOME \"as is\" \\n\n\nEOF\n)\"", []string{"t7", "Review:\n  $HOME \"as is\" \\n"}},
		{"cat heredoc with an escaped delimiter", "hc send t7 \"$(cat <<\\EOF\n$x\nEOF\n)\"", []string{"t7", "$x"}},

		{"variable text", `hc send t7 "$report"`, []string{"t7"}},
		{"variable in text", `hc send t7 "done in $dir"`, []string{"t7"}},
		{"command substitution", `hc send t7 "$(date)"`, []string{"t7"}},
		{"backticks", "hc send t7 \"`date`\"", []string{"t7"}},
		{"expanding heredoc", "hc send t7 \"$(cat <<EOF\n$HOME\nEOF\n)\"", []string{"t7"}},
		{"heredoc with a filter", "hc send t7 \"$(cat <<'EOF' | head -1\nx\nEOF\n)\"", []string{"t7"}},
		{"unquoted substitution", "hc send t7 $(cat <<'EOF'\nx y\nEOF\n)", []string{"t7"}},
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
