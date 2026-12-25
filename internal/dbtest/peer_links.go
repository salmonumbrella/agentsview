package dbtest

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/db"
)

// SeedPeerLinks writes one herdr send and the message it delivered to near,
// and the same text to far, so a replica holding both archives has to keep
// each pair to its own. near and far must be separate archives, which two
// OpenTestDB copies of one template are not.
func SeedPeerLinks(t *testing.T, near, far *db.DB) {
	t.Helper()
	nearID, err := near.GetArchiveID(t.Context())
	require.NoError(t, err)
	farID, err := far.GetArchiveID(t.Context())
	require.NoError(t, err)
	require.NotEqual(t, nearID, farID)
	const osprey, chicks = "Count every osprey nest", "Band the chicks"
	ordinals := map[string]int{}
	seed := func(d *db.DB, session string, at int, command, received string, inherited bool) {
		t.Helper()
		msg := db.Message{
			SessionID: session, Role: "user", IsSystem: true,
			Content: `<hc from="t3 lead">` + received + `</hc>`, SourceSubtype: "peer_message",
			Timestamp: fmt.Sprintf("2026-10-01T10:00:%02dZ", at),
		}
		if command != "" {
			msg = db.Message{
				SessionID: session, Role: "assistant", HasToolUse: true,
				Timestamp: msg.Timestamp,
				ToolCalls: []db.ToolCall{{
					SessionID: session, ToolName: "Bash", Category: "Bash",
					InputJSON: fmt.Sprintf(`{"command":"hc send t7 '%s'"}`, command),
				}},
			}
		}
		if inherited {
			msg.SourceType = "inherited"
		}
		if _, seeded := ordinals[session]; !seeded {
			SeedSession(t, d, session, "project", func(s *db.Session) {
				s.StartedAt = &msg.Timestamp
			})
		}
		msg.Ordinal = ordinals[session]
		ordinals[session]++
		require.NoError(t, d.InsertMessages(t.Context(), []db.Message{msg}))
	}
	seed(near, "lead", 1, osprey, "", false)
	seed(near, "lead", 2, chicks, "", false)
	seed(near, "worker", 5, "", osprey, false)
	seed(near, "fork", 1, osprey, "", true)
	seed(far, "far-lead", 2, osprey, "", false)
	seed(far, "far-worker", 6, "", osprey, false)
	seed(far, "far-worker", 7, "", chicks, false)
}

// AssertPeerLinks checks the peers route of a server reading both archives
// SeedPeerLinks wrote.
func AssertPeerLinks(t *testing.T, h http.Handler) {
	t.Helper()
	link := func(session string) string {
		return `[{"session_id":"` + session + `","agent":"claude","ordinal":0}]`
	}
	for path, want := range map[string]string{
		"lead/messages/0/peers?call_index=0":     link("worker"),
		"worker/messages/0/peers":                link("lead"),
		"far-lead/messages/0/peers?call_index=0": link("far-worker"),
		"far-worker/messages/0/peers":            link("far-lead"),
		// The only received copy of this send is in the other archive.
		"lead/messages/1/peers?call_index=0": `[]`,
		"far-worker/messages/1/peers":        `[]`,
	} {
		assert.JSONEq(t, want, GetPeerLinks(t, h, path), path)
	}
}

// GetPeerLinks returns the body of a peers route, named from its session ID on.
func GetPeerLinks(t *testing.T, h http.Handler, path string) string {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet,
		"http://127.0.0.1:0/api/v1/sessions/"+path, nil)
	req.RemoteAddr = "127.0.0.1:1234"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code, "%s: %s", path, w.Body.String())
	return w.Body.String()
}
