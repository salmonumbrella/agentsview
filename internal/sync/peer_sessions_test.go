package sync_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/testjsonl"
)

func peerTask(body string) string {
	return `<cross-session-message from="uds:/tmp/synthetic/peer.sock" from-name="synthetic-peer">` +
		"\n" + body + "\n</cross-session-message>"
}

func TestSync_ClaudePeerOnlySessionIsTitledAndListed(t *testing.T) {
	t.Parallel()
	env := setupTestEnv(t)
	for id, wrap := range map[string]func(string) string{
		"typed-tasks": func(body string) string { return body },
		"peer-tasks":  peerTask,
	} {
		transcript := testjsonl.NewSessionBuilder()
		for _, task := range []string{"Mend the kite tail", "Tie the bridle", "Patch the sail"} {
			transcript.AddClaudeUser(tsZero, wrap(task)).AddClaudeAssistant(tsZeroS1, "Done.")
		}
		env.writeClaudeSession(t, "proj", id+".jsonl", transcript.String())
	}
	env.engine.SyncAll(t.Context(), nil)

	page, err := env.db.ListSessions(t.Context(), db.SessionFilter{ExcludeOneShot: true})
	require.NoError(t, err)
	titles := map[string]string{}
	prompts := map[string]int{}
	for _, session := range page.Sessions {
		require.NotNil(t, session.FirstMessage, session.ID)
		titles[session.ID] = *session.FirstMessage
		prompts[session.ID] = session.UserMessageCount
	}
	assert.Equal(t, map[string]string{
		"typed-tasks": "Mend the kite tail", "peer-tasks": "Mend the kite tail",
	}, titles)
	assert.Equal(t, map[string]int{"typed-tasks": 3, "peer-tasks": 0}, prompts)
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
		b := testjsonl.NewSessionBuilder()
		if user != "" {
			b.AddClaudeUser(tsZero, user)
		}
		return b.AddClaudeAssistant(tsZeroS1, "Done.").String()
	}
	transcript := chunk("")
	path := env.writeClaudeSession(t, "proj", "appended.jsonl", transcript)
	env.engine.SyncAll(t.Context(), nil)

	steps := []struct {
		name, user string
		want       peerTitleState
	}{
		{"first peer message", peerTask(review), peerTitleState{Title: review, Peers: 1, Messages: 3}},
		{"second peer message", peerTask("Tie the bridle"), peerTitleState{Title: review, Peers: 2, Messages: 5}},
		{"first typed prompt", "Patch the sail", peerTitleState{Title: "Patch the sail", Prompts: 1, Peers: 2, Messages: 7}},
		{"later peer message", peerTask("Fly it"), peerTitleState{Title: "Patch the sail", Prompts: 1, Peers: 3, Messages: 9}},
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
