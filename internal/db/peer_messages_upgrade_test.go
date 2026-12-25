package db_test

import (
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/parser"
)

func TestPeerMessageCountUpgradeFillsStoredSessions(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "sessions.db")
	d, err := db.Open(ctx, path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = d.Close() })
	missing := filepath.Join(t.TempDir(), "gone.jsonl")
	task := `<cross-session-message from="uds:/tmp/peer.sock">` + "\nMend the kite tail\n</cross-session-message>"
	dbtest.SeedSession(t, d, "peers", "kites", func(s *db.Session) { s.FilePath = &missing })
	dbtest.SeedSession(t, d, "typed", "kites", func(s *db.Session) {
		s.FirstMessage, s.UserMessageCount = new("Patch the sail"), 1
	})
	peer := func(sessionID string, ordinal int, content string) db.Message {
		msg := dbtest.UserMsg(sessionID, ordinal, content)
		msg.IsSystem, msg.SourceSubtype = true, parser.SourceSubtypePeerMessage
		return msg
	}
	require.NoError(t, d.ReplaceSessionMessages(ctx, "peers", []db.Message{
		peer("peers", 0, task), dbtest.AsstMsg("peers", 1, "Done."),
		peer("peers", 2, "Tie the bridle"),
	}))
	require.NoError(t, d.ReplaceSessionMessages(ctx, "typed", []db.Message{
		dbtest.UserMsg("typed", 0, "Patch the sail"), peer("typed", 1, "Fly it"),
	}))
	require.NoError(t, d.Close())

	// Return the archive to the shape data version 282 wrote.
	conn, err := sql.Open("sqlite3", path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	rows, err := conn.QueryContext(ctx, `SELECT type, name FROM sqlite_master
		WHERE type IN ('index', 'trigger') AND sql LIKE '%peer_message_count%'`)
	require.NoError(t, err)
	defer rows.Close()
	var drops []string
	for rows.Next() {
		var kind, name string
		require.NoError(t, rows.Scan(&kind, &name))
		drops = append(drops, "DROP "+kind+" "+name)
	}
	require.NoError(t, rows.Err())
	for _, statement := range append(drops,
		"ALTER TABLE sessions DROP COLUMN peer_message_count",
		"UPDATE sessions SET local_modified_at = NULL",
		"PRAGMA user_version = 282",
	) {
		_, err = conn.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
	require.NoError(t, conn.Close())

	type row struct {
		Title    string
		Peers    int
		Modified string
	}
	read := func(d *db.DB, id string) row {
		t.Helper()
		var got row
		require.NoError(t, d.Reader().QueryRow(ctx, `SELECT COALESCE(first_message, ''),
			peer_message_count, COALESCE(local_modified_at, '') FROM sessions WHERE id = ?`, id,
		).Scan(&got.Title, &got.Peers, &got.Modified))
		return got
	}
	upgraded, err := db.Open(ctx, path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = upgraded.Close() })
	assert.False(t, upgraded.NeedsResync(), "no source is reparsed")
	peers, typed := read(upgraded, "peers"), read(upgraded, "typed")
	assert.Equal(t, "Mend the kite tail", peers.Title)
	assert.Equal(t, 2, peers.Peers)
	assert.NotEmpty(t, peers.Modified, "mirrors push the row again")
	assert.Equal(t, "Patch the sail", typed.Title)
	assert.Equal(t, 1, typed.Peers)
	require.NoError(t, upgraded.Close())

	reopened, err := db.Open(ctx, path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	assert.Equal(t, peers, read(reopened, "peers"))
	assert.Equal(t, typed, read(reopened, "typed"))
}
