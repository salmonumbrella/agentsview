package db

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/parser"
)

func peerMsg(sessionID string, ordinal int, content string) Message {
	msg := userMsg(sessionID, ordinal, content)
	msg.IsSystem = true
	msg.SourceSubtype = parser.SourceSubtypePeerMessage
	return msg
}

func TestPeerTitleIsNotClassifiedAsAPrompt(t *testing.T) {
	t.Parallel()
	const review = "You are a code reviewer. Review the code changes shown below."
	d := testDB(t)
	ctx := t.Context()
	messages := []Message{
		peerMsg("peers", 0, review), asstMsg("peers", 1, "Reviewed."),
	}
	session := Session{ID: "peers", Project: "kites", Machine: defaultMachine, Agent: defaultAgent, MessageCount: 2}
	ApplyPeerMessages(&session, messages)
	require.Equal(t, 1, session.PeerMessageCount)
	require.NotNil(t, session.FirstMessage)

	automated := func(step string) {
		t.Helper()
		got, err := d.GetSession(ctx, "peers")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.False(t, got.IsAutomated, step)
	}
	require.NoError(t, d.UpsertSession(ctx, session))
	automated("after the session write")
	require.NoError(t, d.ReplaceSessionMessages(ctx, "peers", messages))
	automated("after the message write")

	_, err := d.getWriter().Exec(ctx, "UPDATE sessions SET automation_audit = 1")
	require.NoError(t, err)
	d.mu.Lock()
	err = d.backfillIsAutomatedLocked(ctx, d.getWriter())
	d.mu.Unlock()
	require.NoError(t, err)
	automated("after the changed-row audit")

	require.NoError(t, d.ForceBackfillIsAutomated(ctx))
	automated("after the full audit")
}
