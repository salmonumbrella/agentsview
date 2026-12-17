package main

import (
	"bytes"
	"encoding/json/v2"
	"io"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/server"
)

func TestPrintRecallHistorySanitizesTerminal(t *testing.T) {
	var out bytes.Buffer
	printRecallHistory(&out, []db.RecallRun{{
		StartedAt: "started\x1b[31m", Kind: "run-kind\x1b[31m", Status: "status\x1b[31m", Generation: "generation\x1b[31m",
	}}, []db.RecallChange{{
		ChangedAt: "changed\x1b[31m", Kind: "kind\x1b[31m", EntryID: "entry\x1b[31m", State: "state\x1b[31m",
		Reason: "reason\x1b[31m", ReplacedBy: "replacement\x1b[31m", PreviousTitle: "title\rspoof", PreviousBody: "body\x1b]52;payload",
	}}, "")
	assert.NotContains(t, out.String(), "\x1b")
	assert.NotContains(t, out.String(), "\r")
	assert.Contains(t, out.String(), "title")
	assert.Contains(t, out.String(), "body")
}

func TestRecallHistoryReaders(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("AGENTSVIEW_DATA_DIR", dir)
	d := dbtest.OpenTestDB(t)
	dbtest.SeedRecallHistory(t, d)
	ln, port := listenLoopback(t)
	srv := startTestServer(t, ln, server.New(config.Config{
		Host: "127.0.0.1", Port: port, DataDir: dir, WriteTimeout: 30 * time.Second,
	}, d, nil).Handler())
	cli := func(args ...string) string {
		t.Helper()
		out, err := executeCommand(newRootCommand(), append([]string{"recall", "--server", srv.URL}, args...)...)
		require.NoError(t, err)
		return out
	}
	get := func(path string, code int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/api/v1/recall/"+path, nil)
		require.NoError(t, err)
		resp, err := srv.Client().Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, code, resp.StatusCode, string(b))
		return string(b)
	}
	var page db.RecallChanges
	require.NoError(t, json.Unmarshal([]byte(cli("changes", "--json", "--limit", "2")), &page))
	require.Len(t, page.Changes, 2)
	assert.NotEmpty(t, page.NextCursor)
	assert.Equal(t, "sensitive title", page.Changes[1].PreviousTitle)
	id := strconv.FormatInt(page.Changes[1].RunID, 10)
	assert.Contains(t, cli("runs", "show", id), "sensitive body")
	assert.Contains(t, get("runs/"+id, 200), "sensitive body")
	dbtest.RetractRecallHistory(t, d)
	for _, out := range []string{
		get("runs", 200), get("runs/"+id, 200), get("changes", 200),
		cli("runs", "--json"), cli("runs", "show", id, "--json"), cli("changes", "--json"),
		cli("changes"), cli("runs", "show", id),
	} {
		assert.NotEmpty(t, out)
		assert.NotContains(t, out, "sensitive")
		assert.NotContains(t, out, "previous_title")
		assert.NotContains(t, out, "previous_body")
	}
	assert.Contains(t, cli("runs", "show", id), "transcript-changed")
	assert.Contains(t, cli("changes", "--cursor", page.NextCursor), "privacy-retraction")
	assert.Contains(t, get("changes", 200), "privacy-retraction")
	assert.Contains(t, cli("runs"), "reconcile")
	assert.Contains(t, get("runs", 200), `"total":`)
	var future db.RecallChanges
	require.NoError(t, json.Unmarshal([]byte(cli("changes", "--json", "--since", "2099-01-01T00:00:00Z")), &future))
	assert.Empty(t, future.Changes)
}
