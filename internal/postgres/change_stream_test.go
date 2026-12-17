package postgres

import (
	"encoding/base64"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestHubChangePositionResume(t *testing.T) {
	head := hubChangePosition{Version: 1, Kind: "hub-sessions", Journal: "7", Phase: "log", Revision: 5}
	position := func(phase string, revision int64, session string) hubChangePosition {
		p := head
		p.Phase, p.Revision, p.Session = phase, revision, session
		return p
	}
	for _, p := range []hubChangePosition{position("log", 3, "a"), position("log", 0, ""), position("base", 0, "a")} {
		cursor, err := p.encode()
		require.NoError(t, err)
		got, ok := head.resume(cursor)
		assert.True(t, ok)
		assert.Equal(t, p, got)
	}
	wrongVersion, wrongKind, wrongJournal := head, head, head
	wrongVersion.Version++
	wrongKind.Kind = "other"
	wrongJournal.Journal = "8"
	invalid := []hubChangePosition{
		wrongVersion, wrongKind, wrongJournal,
		position("log", 6, ""), position("log", -1, ""),
		position("base", 1, "a"), position("base", 0, ""),
		position("log", 0, "a"), position("other", 0, ""), position("log", 1, "a\x00b"),
	}
	var cursors []string
	for _, p := range invalid {
		cursor, err := p.encode()
		require.NoError(t, err)
		cursors = append(cursors, cursor)
	}
	for _, raw := range []string{
		`{"version":1,"kind":"hub-sessions","journal":"7","phase":"log","revision":"5"}`,
		`{ "version":1,"kind":"hub-sessions","journal":"7","phase":"log","revision":"5","session":""}`,
	} {
		cursors = append(cursors, base64.RawURLEncoding.EncodeToString([]byte(raw)))
	}
	for _, cursor := range cursors {
		got, ok := head.resume(cursor)
		assert.False(t, ok, cursor)
		assert.Equal(t, position("base", 0, ""), got, cursor)
	}
}
