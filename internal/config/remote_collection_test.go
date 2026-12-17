package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/parser"
)

func TestRemoteCollectionSources(t *testing.T) {
	home := canonicalTempDir(t)
	setTestHome(t, home)
	dir := setupTestEnv(t)
	const sources = `
[[session_sources]]
agent = "claude"
dir = "~/personal"

[[session_sources]]
agent = "claude"
dir = "~/company"
machine = "workstation"
`
	initial, err := LoadMinimal()
	require.NoError(t, err)
	const pair = `{agent="claude", dir="~/personal/."}`
	for _, tc := range []struct{ name, policy, wantErr, body, state string }{
		{"absent", "", "", "", "absent"},
		{"deny all", "[]", "", "", "empty"},
		{"one", "[" + pair + "]", "", "", "one"},
		{"local ID", "[" + pair + "]", "", "remote_collection_sources = [" + pair + "]\n" + `
[[session_sources]]
agent = "claude"
dir = "~/personal"
machine = "` + initial.InstallationID + `"

[[session_sources]]
agent = "claude"
dir = "~/company"
machine = "workstation"
`, "one"},
		{"misplaced", "[]", "top level", sources + "remote_collection_sources = []", ""},
		{"removed", `[` + pair + `, {agent="claude", dir="~/removed"}]`, `entry 2 (claude): dir "~/removed" matches no [[session_sources]] entry`, "", ""},
		{"default", `[{agent="claude",dir="~/.claude/projects"}]`, "matches no [[session_sources]] entry", "", ""},
		{"wrong agent", `[{agent="codex",dir="~/personal"}]`, "matches no [[session_sources]] entry", "", ""},
		{"unknown", `[{agent="unknown",dir="~/personal"}]`, "unknown agent", "", ""},
		{"blocked", `[{agent="trae",dir="~/personal"}]`, "blocked", "", ""},
		{"nonlocal", `[{agent="claude",dir="~/company"}]`, "another machine", "", ""},
		{"duplicate", `[` + pair + `, {agent="claude",dir="~/personal"}]`, "duplicate", "", ""},
		{"extra key", `[{agent="claude",dir="~/personal",machine="other"}]`, "machine", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := sources
			if tc.policy != "" {
				body = "remote_collection_sources = " + tc.policy + "\n" + sources
			}
			if tc.body != "" {
				body = tc.body
			}
			require.NoError(t, os.WriteFile(filepath.Join(dir, configFileName), []byte(body), 0o600))
			cfg, err := LoadMinimal()
			if tc.wantErr != "" {
				require.ErrorContains(t, err, "remote_collection_sources")
				require.ErrorContains(t, err, tc.wantErr)
				_, err = LoadReadOnlyFor(ScopeLocal)
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Contains(t, cfg.ResolveDirs(parser.AgentClaude), filepath.Join(home, "company"))
			require.NoError(t, cfg.SaveSettings(map[string]any{"no_browser": true}))
			saved, err := LoadReadOnlyFor(ScopeLocal)
			require.NoError(t, err)
			switch tc.state {
			case "absent":
				assert.Nil(t, saved.RemoteCollection)
			case "empty":
				assert.NotNil(t, saved.RemoteCollection)
				assert.Empty(t, saved.RemoteCollection)
			case "one":
				assert.Equal(t, []string{filepath.Join(home, "personal")}, saved.RemoteCollection[parser.AgentClaude])
			}
		})
	}
}

func TestAdoptSessionSourcesClonesRemoteCollection(t *testing.T) {
	saved := Config{RemoteCollection: map[parser.AgentType][]string{parser.AgentClaude: {"/personal"}}}
	var running Config
	running.AdoptSessionSources(saved)
	saved.RemoteCollection[parser.AgentClaude][0] = "changed"
	assert.Equal(t, []string{"/personal"}, running.RemoteCollection[parser.AgentClaude])
}
