package parser

import (
	"encoding/json/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDetachedCommandWrappers(t *testing.T) {
	for _, command := range []string{
		`bash -c 'sleep 100 &'`, `sh -c 'sleep 100 &'`, `zsh -c 'sleep 100 &'`,
		`timeout 5 nohup sleep 100`, `env X=1 nohup sleep 100`, `sudo nohup sleep 100`,
		`nice nohup sleep 100`, `nohup sleep 100`, `setsid sleep 100`, `time nohup sleep 100`, `exec nohup sleep 100`,
		`bash -c '`, `env -u X nohup sleep 5`, `timeout -k 5 10 nohup sleep 5`,
		`sudo -n -u user setsid sleep 5`, `nice -n 5 nohup sleep 5`, `bash -lc 'sleep 5 &'`,
		`bash -c "$script"`, `sudo -b sleep 5`, `exec -a name nohup sleep 5`,
	} {
		t.Run(command, func(t *testing.T) {
			input, err := json.Marshal(map[string]string{"command": command})
			require.NoError(t, err)
			require.True(t, DetachedCommand(string(input)))
		})
	}
	for _, command := range []string{
		`env -u X sleep 100`, `timeout -s TERM 5 sleep 100`, `sudo -u user sleep 100`,
		`nice -n 5 sleep 100`, `exec -a name sleep 100`, `sh script.sh`,
		`bash -c 'echo done'`, `env X=1 echo done`, `timeout 5 echo done`, `sudo echo done`, `nice echo done`, `time echo done`, `exec echo done`, `time -p sleep 100`,
	} {
		input, err := json.Marshal(map[string]string{"command": command})
		require.NoError(t, err)
		require.False(t, DetachedCommand(string(input)), command)
	}
	for _, in := range []string{
		`{"command":"sleep 1 &"}`, `{"command":"sleep 1; disown"}`,
		`{"command":"true","run_in_background":true}`, `{"command":"true","async":true}`,
	} {
		require.True(t, DetachedCommand(in), in)
	}
	for _, in := range []string{
		`{"cmd":"ls -la"}`,
		`{"command":"git status"}`,
		`{"command":["bash","-lc","git status"]}`,
		`{"command":["bash","-c","git status"]}`,
		`{"cmd":"bash -lc 'git status'"}`,
		`{"cmd":"bash scripts/test.sh"}`,
		`{"cmd":"timeout -k 5 30 go test ./..."}`,
		`{"cmd":"sudo -n true"}`,
		`{"cmd":"cd /tmp && ls"}`,
		`{"cmd":"cat <<EOF\nhi\nEOF"}`,
	} {
		require.False(t, DetachedCommand(in), in)
	}
}
