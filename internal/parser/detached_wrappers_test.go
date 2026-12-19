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
		`bash -c '`, `env -u X sleep 100`, `timeout -s TERM 5 sleep 100`, `sudo -u user sleep 100`,
		`nice -n 5 sleep 100`, `exec -a name sleep 100`, `sh script.sh`,
	} {
		t.Run(command, func(t *testing.T) {
			input, err := json.Marshal(map[string]string{"command": command})
			require.NoError(t, err)
			require.True(t, DetachedCommand(string(input)))
		})
	}
	for _, command := range []string{`bash -c 'echo done'`, `env X=1 echo done`, `timeout 5 echo done`, `sudo echo done`, `nice echo done`, `time echo done`, `exec echo done`, `time -p sleep 100`} {
		input, err := json.Marshal(map[string]string{"command": command})
		require.NoError(t, err)
		require.False(t, DetachedCommand(string(input)), command)
	}
}
