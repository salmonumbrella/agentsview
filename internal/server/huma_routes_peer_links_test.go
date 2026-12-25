package server_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/peerlink"
	"go.kenn.io/agentsview/internal/server"
)

func TestPeerLinksRoute(t *testing.T) {
	t.Parallel()
	te := setup(t)
	te.seedSession(t, "lead", "project", 1)
	te.seedSession(t, "worker", "project", 1)
	te.seedMessages(t, "lead", 1, func(_ int, m *db.Message) {
		m.Role, m.Timestamp, m.HasToolUse = "assistant", "2026-10-01T10:00:00Z", true
		m.ToolCalls = []db.ToolCall{
			{SessionID: "lead", ToolName: "Bash", Category: "Bash", InputJSON: `{"command":"ls"}`},
			{SessionID: "lead", ToolName: "Bash", Category: "Bash", InputJSON: `{"command":"hc send t7 go"}`, CallIndex: 1},
		}
	})
	te.seedMessages(t, "worker", 1, func(_ int, m *db.Message) {
		m.Content, m.Timestamp = `<hc from="t3 lead">go</hc>`, "2026-10-01T10:00:05Z"
		m.IsSystem, m.SourceSubtype = true, "peer_message"
	})

	links := func(path string) []peerlink.Link {
		w := te.get(t, path)
		assertStatus(t, w, http.StatusOK)
		return decode[[]peerlink.Link](t, w)
	}
	receiver := []peerlink.Link{{SessionID: "worker", Agent: "claude", Ordinal: 0}}
	assert.Equal(t, receiver, links("/api/v1/sessions/lead/messages/0/peers?call_index=1"))
	assert.Empty(t, links("/api/v1/sessions/lead/messages/0/peers?call_index=0"))
	assert.Equal(t, []peerlink.Link{{SessionID: "lead", Agent: "claude", Ordinal: 0}},
		links("/api/v1/sessions/worker/messages/0/peers"))

	// A server reading a replica matches the rows that store reads.
	cfg := config.Config{Host: "127.0.0.1"}
	mirror := server.New(cfg, peerReplica{readOnlyTestStore{Store: te.db}, peerlink.Local(te.db.Reader())}, nil)
	te.handler = wrapTestHandler(cfg, mirror.Handler())
	assert.Equal(t, receiver, links("/api/v1/sessions/lead/messages/0/peers?call_index=1"))
}

// peerReplica is a read-only store that reads peer rows itself.
type peerReplica struct {
	readOnlyTestStore
	peerlink.Source
}
