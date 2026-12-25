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
		{"after sleep", `{"command":"sleep 30 && hc read t7"}`, true},
		{"under timeout", `{"command":"timeout 10 hc read t7"}`, true},
		{"substitution", `{"command":"echo \"$(hc read t7)\""}`, true},
		{"nested shell", `{"command":["bash","-lc","hc read t7"]}`, true},
		{"codex cmd", `{"cmd":"hc read t7"}`, true},
		{"tmux capture-pane", `{"command":"tmux capture-pane -p -t agent"}`, true},
		{"tmux capturep on a socket", `{"command":"tmux -L work capturep -p"}`, true},
		{"mentioned in grep", `{"command":"grep \"hc read\" notes.md"}`, false},
		{"mentioned in heredoc", `{"command":"cat <<'EOF'\nhc read t7\ntmux capture-pane\nEOF"}`, false},
		{"other hc command", `{"command":"hc ls"}`, false},
		{"other tmux command", `{"command":"tmux kill-session -t capture-pane"}`, false},
		{"function never called", `{"command":"peek() { hc read t7; }"}`, false},
		{"no command", `{"session_id":1,"chars":""}`, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, ReadsTerminal(tt.input))
		})
	}
}
