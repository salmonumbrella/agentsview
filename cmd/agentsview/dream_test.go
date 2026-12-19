package main

import (
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/dream"
)

func isolatedDreamCLI(t *testing.T) string {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	t.Setenv("CODEX_HOME", "")
	t.Setenv("CLAUDE_CONFIG_DIR", "")
	t.Setenv("PI_CODING_AGENT_DIR", "")
	t.Setenv("OPENAI_API_KEY", "")
	t.Setenv("AGENTSVIEW_NO_DAEMON", "1")
	t.Setenv("AGENTSVIEW_SERVER_TOKEN", "")
	t.Setenv("AGENTSVIEW_SIGNING_URL", "")
	t.Setenv("AGENTSVIEW_SIGNING_KEY_ID", "")
	t.Setenv("AGENTSVIEW_SIGNING_KEY_FILE", "")
	return testDataDir(t)
}

func TestDreamCLIRequiresMachine(t *testing.T) {
	isolatedDreamCLI(t)
	for _, subcommand := range []string{"run", "digest", "findings"} {
		t.Run(subcommand, func(t *testing.T) {
			_, _, err := runInsightCommand(t, "dream", subcommand)
			require.ErrorContains(t, err, "machine")
		})
	}
}

func TestDreamCLIReadsExplicitServer(t *testing.T) {
	dataDir := isolatedDreamCLI(t)
	tokenFile := filepath.Join(dataDir, "remote.token")
	require.NoError(t, os.WriteFile(tokenFile, []byte("fixture-token\n"), 0o600))
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture-token" {
			http.Error(w, "missing fixture authorization", http.StatusUnauthorized)
			return
		}
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/dream/digest" || r.URL.Query().Get("machine") != "machine-a" {
			http.Error(w, "wrong machine", http.StatusBadRequest)
			return
		}
		date := r.URL.Query().Get("date")
		if date == "2026-01-01" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"dream digest not found"}`))
			return
		}
		if date == "" {
			date = "2026-01-03"
		}
		writeInsightJSON(t, w, dream.Digest{
			Machine: "machine-a", Date: date, Timezone: "UTC", Findings: []dream.Finding{
				{Candidate: dream.Candidate{ID: "sample"}, Decision: "skipped"},
			},
		})
	}))
	t.Cleanup(ts.Close)
	for _, date := range []string{"", "2026-01-02"} {
		args := []string{"dream", "digest", "--server", ts.URL, "--server-token-file", tokenFile, "--machine", "machine-a", "--json"}
		want := "2026-01-03"
		if date != "" {
			args = append(args, "--date", date)
			want = date
		}
		out, _, err := runInsightCommand(t, args...)
		require.NoError(t, err)
		var digest dream.Digest
		require.NoError(t, json.Unmarshal([]byte(out), &digest))
		require.Equal(t, "machine-a", digest.Machine)
		require.Equal(t, want, digest.Date)
	}

	_, _, err := runInsightCommand(t, "dream", "digest", "--server", ts.URL, "--server-token-file", tokenFile, "--machine", "machine-a", "--date", "2026-01-01")
	require.ErrorContains(t, err, "dream digest not found")
	ts.Close()
	for _, subcommand := range []string{"digest", "run"} {
		_, _, err := runInsightCommand(t, "dream", subcommand, "--server", ts.URL, "--server-token-file", tokenFile, "--machine", "machine-a")
		require.ErrorContains(t, err, "connect")
	}
}

func TestDreamCLIDistinguishesMissingRemoteRoute(t *testing.T) {
	isolatedDreamCLI(t)
	for _, tc := range []struct {
		name    string
		handler http.Handler
	}{
		{name: "missing_route", handler: http.NotFoundHandler()},
		{name: "spa_fallback", handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<!doctype html><html><head><title>AgentsView</title></head><body></body></html>`))
		})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ts := httptest.NewServer(tc.handler)
			t.Cleanup(ts.Close)
			for _, subcommand := range []string{"digest", "findings"} {
				_, _, err := runInsightCommand(t, "dream", subcommand, "--server", ts.URL, "--machine", "machine-a")
				require.ErrorContains(t, err, "this daemon does not serve dream digests")
			}
		})
	}
}

func TestDreamCLIRejectsReplicaWrites(t *testing.T) {
	isolatedDreamCLI(t)
	_, _, err := runInsightCommand(t, "dream", "run", "--pg", "--machine", "machine-a")
	require.ErrorContains(t, err, "--pg is read-only")
}

func TestDreamCLIRunWithoutDaemon(t *testing.T) {
	dataDir := isolatedDreamCLI(t)
	archive := filepath.Join(dataDir, "sessions.db")
	require.NoError(t, dbtest.OpenTestDBAt(t, archive).Close())
	configPath := filepath.Join(dataDir, "config.toml")
	require.NoError(t, os.WriteFile(configPath, []byte("[dream]\nenabled = true\nmachine = \"machine-a\"\ntimezone = \"UTC\"\n"), 0o600))

	out, _, err := runInsightCommand(t, "dream", "run", "--machine", "machine-a", "--date", "2026-01-01", "--json")
	require.NoError(t, err)
	var result dream.Digest
	require.NoError(t, json.Unmarshal([]byte(out), &result))
	d := dbtest.OpenTestDBAt(t, archive)
	saved, err := d.DreamDigest(t.Context(), "machine-a", "2026-01-01")
	require.NoError(t, err)
	require.Equal(t, result, saved)
	require.Empty(t, result.Findings)
}
