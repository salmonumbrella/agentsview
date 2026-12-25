package sync_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/testjsonl"
)

func peerTask(body string) string {
	return `<cross-session-message from="uds:/tmp/synthetic/peer.sock" from-name="synthetic-peer">` +
		"\n" + body + "\n</cross-session-message>"
}

type peerTitleState struct {
	Title                    string
	Prompts, Peers, Messages int
	Automated                bool
}

func readPeerTitleState(t *testing.T, env *testEnv, id string) peerTitleState {
	t.Helper()
	session, err := env.db.GetSession(t.Context(), id)
	require.NoError(t, err)
	require.NotNil(t, session)
	state := peerTitleState{
		Prompts: session.UserMessageCount, Peers: session.PeerMessageCount,
		Messages: session.MessageCount, Automated: session.IsAutomated,
	}
	if session.FirstMessage != nil {
		state.Title = *session.FirstMessage
	}
	return state
}

// Each appended chunk must leave the row a fresh full parse would write.
func TestSync_ClaudePeerAppendMatchesFullParse(t *testing.T) {
	t.Parallel()
	// A built-in automation pattern: a peer title must not classify the session.
	const review = "You are a code reviewer. Review the kite."
	env := setupTestEnv(t)
	chunk := func(user string) string {
		return testjsonl.NewSessionBuilder().
			AddClaudeUser(tsZero, user).
			AddClaudeAssistant(tsZeroS1, "Done.").String()
	}
	transcript := testjsonl.NewSessionBuilder().
		AddClaudeUser(tsZero, "<task-notification>\n<summary>Kite build finished</summary>\n</task-notification>").
		AddClaudeAssistant(tsZeroS1, "Done.").String()
	path := env.writeClaudeSession(t, "proj", "appended.jsonl", transcript)
	env.engine.SyncAll(t.Context(), nil)

	steps := []struct {
		name, user string
		want       peerTitleState
	}{
		{"first peer message", peerTask(review), peerTitleState{Title: review, Peers: 1, Messages: 4}},
		{"second peer message", peerTask("Tie the bridle"), peerTitleState{Title: review, Peers: 2, Messages: 6}},
		{"first typed prompt", "Patch the sail", peerTitleState{Title: "Patch the sail", Prompts: 1, Peers: 2, Messages: 8}},
	}
	for _, step := range steps {
		added := chunk(step.user)
		transcript += added
		dbtest.WriteTestFile(t, path, []byte(transcript))
		env.engine.SyncAll(t.Context(), nil)
		assert.Equal(t, step.want, readPeerTitleState(t, env, "appended"), step.name)

		fresh := setupTestEnv(t)
		fresh.writeClaudeSession(t, "proj", "appended.jsonl", transcript)
		fresh.engine.SyncAll(t.Context(), nil)
		assert.Equal(t, step.want, readPeerTitleState(t, fresh, "appended"), "full parse after %s", step.name)
	}
}
