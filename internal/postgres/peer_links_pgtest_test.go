//go:build pgtest

package postgres

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/server"
	"go.kenn.io/agentsview/internal/storage"
)

func TestPGPeerLinks(t *testing.T) {
	t.Parallel()
	near, far := testDB(t), testDB(t)
	dbtest.SeedPeerLinks(t, near, far)
	pgURL := testPGStoreURL(t)
	for machine, local := range map[string]*db.DB{"near": near, "far": far} {
		syncer, err := New(t.Context(), pgURL, testSchema, local, machine, true, storage.PusherOptions{})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, syncer.Close()) })
		require.NoError(t, syncer.EnsureSchema(t.Context()))
		_, err = syncer.Push(t.Context(), false, nil)
		require.NoError(t, err)
	}
	store, err := NewStore(t.Context(), pgURL, testSchema, true)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	cfg := config.Config{Host: "127.0.0.1", DataDir: t.TempDir()}
	dbtest.AssertPeerLinks(t, server.New(cfg, store, nil).Handler())
}

// The hosted store stores raw uploads under row IDs that its callers never see.
func TestPGHostedPeerLinksUsePublicIDs(t *testing.T) {
	t.Parallel()
	f := newProjectionFixture(t)
	for _, side := range []struct {
		name    string
		message parser.ParsedMessage
	}{
		{"lead", parser.ParsedMessage{Role: parser.RoleAssistant, ToolCalls: []parser.ParsedToolCall{{
			ToolUseID: "call-1", ToolName: "Bash", Category: "Bash",
			InputJSON: `{"command":"hc send t7 'Count every osprey nest'"}`,
		}}}},
		{"worker", parser.ParsedMessage{
			Role: parser.RoleUser, IsSystem: true, SourceSubtype: "peer_message",
			Content: `<hc from="t3 lead">Count every osprey nest</hc>`,
		}},
	} {
		outcome := projectionOutcome(side.name)
		result := &outcome.Outcome.Results[0].Result
		result.Session.ID, result.Session.SourceSessionID = "codex:"+side.name, side.name
		side.message.Timestamp = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		result.Messages = []parser.ParsedMessage{side.message}
		manifest, _ := f.accept(t, "device-"+side.name, "capture-"+side.name, "")
		require.NoError(t, f.sink.Project(t.Context(), f.lease(t, manifest), manifest, outcome))
	}
	h, err := NewHostedStore(t.Context(), f.dsn, f.schema, f.tenant, false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, h.Close()) })

	cfg := config.Config{Host: "127.0.0.1", DataDir: t.TempDir()}
	app := server.New(cfg, h, nil).Handler()
	assert.JSONEq(t, `[{"session_id":"codex:worker","agent":"codex","ordinal":0}]`,
		dbtest.GetPeerLinks(t, app, "codex:lead/messages/0/peers?call_index=0"))
	assert.JSONEq(t, `[{"session_id":"codex:lead","agent":"codex","ordinal":0}]`,
		dbtest.GetPeerLinks(t, app, "codex:worker/messages/0/peers"))
}
