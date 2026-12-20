package main

import (
	"bytes"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
)

func TestSkillsUsage(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	data := []byte(`{"targets":[{"name":"claude","skills":[{"name":"review","description_tokens":150},{"name":"idle","description_tokens":50}]},{"name":"unknown","skills":[{"name":"idle","description_tokens":160}]}]}`)
	listings, err := parseSkillInventory(data)
	require.NoError(t, err)
	rows := []db.SkillAnalyticsRow{
		{SessionID: "c", SkillName: "review", Agent: "codex", Count: 2, LastUsedAt: "2026-11-20T12:00:00Z"},
		{SessionID: "c", SkillName: "review", Agent: "codex", Count: 3, LastUsedAt: "2026-11-20T11:59:59Z"},
		{SessionID: "a", SkillName: "past", Agent: "claude", Count: 1, LastUsedAt: "2025-01-01T12:00:00Z"},
		{SessionID: "b", SkillName: "past", Agent: "codex", Count: 2, LastUsedAt: "2026-12-19T17:00:00+01:00"},
	}
	report := buildSkillReport(rows, listings, now, "calls", "")
	require.Len(t, report.Rows, 3)
	review := report.Rows[0]
	assert.Equal(t, "review", review.Name)
	assert.Equal(t, 5, review.Calls)
	assert.Equal(t, 2, review.Recent)
	assert.Equal(t, 1, review.Sessions)
	require.Len(t, review.Breakdown, 2)
	assert.True(t, review.Breakdown[0].Observed)
	assert.Zero(t, review.Breakdown[0].Calls)
	assert.Empty(t, review.Breakdown[1].SessionIDs)
	assert.Nil(t, report.Rows[1].Tokens)
	assert.Equal(t, 2, report.Rows[1].Sessions)
	for order, want := range map[string]string{"last": "past", "sessions": "past", "tokens": "idle"} {
		assert.Equal(t, want, buildSkillReport(rows, listings, now, order, "").Rows[0].Name)
	}
	var out bytes.Buffer
	require.NoError(t, printSkillReport(&out, report))
	assert.Contains(t, out.String(), "no data")
	assert.Contains(t, out.String(), "~150")
	one := buildSkillReport(rows, listings, now, "calls", "review")
	require.Len(t, one.Rows, 1)
	assert.Equal(t, []string{"c"}, one.Rows[0].Breakdown[1].SessionIDs)
	assert.Contains(t, one.Coverage, "claude")
}

func TestSkillsUsageBadInventory(t *testing.T) {
	for _, input := range []string{`{}`, `{"targets":[{"name":"pi","skills":[{"name":"x"}]}]}`, `{"targets":[{"name":"pi","skills":[{"name":"x","description_tokens":0},{"name":"x","description_tokens":1}]}]}`} {
		_, err := parseSkillInventory([]byte(input))
		assert.Error(t, err)
	}
}

func TestSkillsUsageLocalArchive(t *testing.T) {
	isolateDirectCLISources(t)
	dir := testDataDir(t)
	ctx := t.Context()
	database, err := db.Open(ctx, filepath.Join(dir, "sessions.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = database.Close() })
	const ts = "2024-02-01T10:00:00Z"
	require.NoError(t, database.UpsertSession(ctx, db.Session{ID: "sample", Project: "sample", Agent: "codex", StartedAt: new(ts), MessageCount: 1}))
	require.NoError(t, database.InsertMessages(ctx, []db.Message{{SessionID: "sample", Role: "assistant", Timestamp: ts, HasToolUse: true, ToolCalls: []db.ToolCall{{SessionID: "sample", ToolName: "Skill", Category: "Skill", SkillName: "review"}}}}))
	path := filepath.Join(dir, "inventory.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"targets":[{"name":"codex","skills":[{"name":"review","description_tokens":70}]}]}`), 0600))
	var out bytes.Buffer
	cmd := newSkillsCommand()
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"usage", "--skill", "review", "--inventory", path, "--format", "json"})
	require.NoError(t, cmd.ExecuteContext(ctx))
	var report skillReport
	require.NoError(t, json.Unmarshal(out.Bytes(), &report))
	require.Len(t, report.Rows, 1)
	assert.Equal(t, 1, report.Rows[0].Calls)
	require.Len(t, report.Rows[0].Breakdown, 1)
	assert.Equal(t, []string{"sample"}, report.Rows[0].Breakdown[0].SessionIDs)
	assert.Equal(t, new(70), report.Rows[0].Tokens)
}
