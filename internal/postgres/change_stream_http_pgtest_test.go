//go:build pgtest

package postgres

import (
	"bufio"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/server"
)

func TestChangeStreamHubHTTP(t *testing.T) {
	t.Parallel()
	_, syncer, store := newUsageJournalFixture(t)
	_, err := syncer.pg.ExecContext(t.Context(), `INSERT INTO sessions(id,machine,project,agent) VALUES('http-session','machine','sample','codex')`)
	require.NoError(t, err)
	cfg, err := config.Default()
	require.NoError(t, err)
	cfg.DataDir = t.TempDir()
	app := server.New(cfg, store, nil)
	httpServer := httptest.NewServer(app.Handler())
	t.Cleanup(httpServer.Close)
	client := &http.Client{Timeout: 10 * time.Second}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, httpServer.URL+"/api/v1/changes/stream", nil)
	require.NoError(t, err)
	req.Host = "localhost:8080"
	resp, err := client.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = resp.Body.Close() })
	require.Equal(t, http.StatusOK, resp.StatusCode)
	scanner := bufio.NewScanner(resp.Body)
	readEvent := func() (string, string) {
		t.Helper()
		var name, data string
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" && name != "" {
				return name, data
			}
			if value, ok := strings.CutPrefix(line, "event: "); ok {
				name = value
			}
			if value, ok := strings.CutPrefix(line, "data: "); ok {
				data = value
			}
		}
		require.NoError(t, scanner.Err())
		t.Fatal("stream ended before event")
		return "", ""
	}
	name, _ := readEvent()
	assert.Equal(t, "ready", name)
	name, data := readEvent()
	assert.Equal(t, "changes", name)
	var event struct {
		Reset    bool `json:"reset"`
		Sessions []struct {
			SessionID string `json:"session_id"`
		} `json:"sessions"`
	}
	require.NoError(t, json.Unmarshal([]byte(data), &event))
	assert.True(t, event.Reset)
	require.Len(t, event.Sessions, 1)
	assert.Equal(t, "http-session", event.Sessions[0].SessionID)
}
