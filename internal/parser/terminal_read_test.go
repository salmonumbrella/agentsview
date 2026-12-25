package parser

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestReadsTerminal(t *testing.T) {
	for _, tt := range []struct {
		name, input string
		want        bool
	}{
		{"hc read", `{"command":"hc read t7"}`, true},
		{"hc json read", `{"command":"hc --json read t7"}`, true},
		{"hc by path", `{"command":"/usr/local/bin/hc read t7 --lines 40"}`, true},
		{"piped", `{"command":"hc read t7 | tail -40"}`, true},
		{"under timeout", `{"command":"timeout 10 hc read t7"}`, true},
		{"plain variable", `{"command":"hc read \"$PANE\""}`, true},
		{"nested shell", `{"command":["bash","-lc","hc read t7"]}`, true},
		{"codex cmd", `{"cmd":"hc read t7"}`, true},
		{"tmux capture-pane", `{"command":"tmux capture-pane -p -t agent"}`, true},
		{"tmux capturep on a socket", `{"command":"tmux -L work capturep -p"}`, true},
		{"tmux clustered -p", `{"command":"tmux capture-pane -ept agent"}`, true},
		{"tmux -p after a value", `{"command":"tmux capture-pane -S -200 -p"}`, true},
		{"tmux variable joined to -t", `{"command":"tmux capture-pane -t\"$PANE\" -p"}`, true},
		{"tmux variable joined to -pt", `{"command":"tmux capture-pane -pt\"$PANE\""}`, true},
		{"tmux quoted -t with a variable", `{"command":"tmux capture-pane \"-t$PANE\" -p"}`, true},
		{"tmux quoted -pt with a variable", `{"command":"tmux capture-pane \"-pt$PANE\""}`, true},
		{"tmux chained command", `{"command":"tmux capture-pane -p \\; save-buffer out"}`, false},
		{"variable as the command", `{"command":"$CMD read t7"}`, false},
		{"tmux into a buffer", `{"command":"tmux capture-pane -t agent"}`, false},
		{"tmux capital -P", `{"command":"tmux capture-pane -P -t agent"}`, false},
		{"tmux p in a value", `{"command":"tmux capture-pane -tproject"}`, false},
		{"after another command", `{"command":"kitectl; hc read t7"}`, false},
		{"after a failed command", `{"command":"kitectl || hc read t7"}`, false},
		{"after sleep", `{"command":"sleep 30 && hc read t7"}`, false},
		{"later pipeline stage", `{"command":"kitectl | hc read t7"}`, false},
		{"nested shell running more", `{"command":["bash","-lc","kitectl; hc read t7"]}`, false},
		{"two scripts", `{"commands":["kitectl","hc read t7"]}`, false},
		{"substitution in an assignment", `{"command":"TARGET=$(kitectl) hc read t7"}`, false},
		{"substitution in an argument", `{"command":"hc read $(kitectl)"}`, false},
		{"process substitution", `{"command":"hc read t7 < <(kitectl)"}`, false},
		{"nested shell substitution", `{"command":["bash","-lc","hc read $(kitectl)"]}`, false},
		{"substitution", `{"command":"echo \"$(hc read t7)\""}`, false},
		{"mentioned in grep", `{"command":"grep \"hc read\" notes.md"}`, false},
		{"mentioned in heredoc", `{"command":"cat <<'EOF'\nhc read t7\ntmux capture-pane\nEOF"}`, false},
		{"other hc command", `{"command":"hc ls"}`, false},
		{"other tmux command", `{"command":"tmux kill-session -t capture-pane"}`, false},
		{"function and its call", `{"command":"peek() { hc read t7; }; peek"}`, false},
		{"no command", `{"session_id":1,"chars":""}`, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, ReadsTerminal(tt.input))
		})
	}
}

// The script shapes are those of TestReadsTerminal.
func TestWaitsForHelper(t *testing.T) {
	for _, tt := range []struct {
		name, input string
		want        bool
	}{
		{"hc wait", `{"command":"hc wait --children all"}`, true},
		{"hc json wait", `{"command":"hc --json wait t7"}`, true},
		{"after another command", `{"command":"kitectl; hc wait t7"}`, false},
		{"before another command", `{"command":"hc wait t7 && kitectl"}`, false},
		{"mentioned in grep", `{"command":"grep \"hc wait\" notes.md"}`, false},
		{"other hc command", `{"command":"hc read t7"}`, false},
		{"other program", `{"command":"kitectl wait t7"}`, false},
		{"help", `{"command":"hc wait --help"}`, false},
		{"short help", `{"command":"hc --json wait -h"}`, false},
		{"code mode const command", `const c = "hc wait t7"; await tools.exec_command({cmd: c});`, true},
		{"code mode after a runtime command", `const cmd = "kitectl"; await tools.exec_command({cmd}); await tools.exec_command({cmd: "hc wait t7"});`, false},
		{"code mode wait and patch", `await tools.exec_command({cmd: "hc wait t7"}); await tools.apply_patch("*** Begin Patch");`, false},
		{"code mode line break before the method", "await tools\n.exec_command({cmd: \"hc wait t7\"});", true},
		{"code mode wait in a try", `try { await tools.exec_command({cmd: "hc wait t7"}); } catch (e) { text(e); }`, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, WaitsForHelper(tt.input))
		})
	}
}
