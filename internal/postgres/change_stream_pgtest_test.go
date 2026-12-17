//go:build pgtest

package postgres

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/storage"
)

func readHubChanges(t *testing.T, store *Store, after string) db.ChangeStreamBatch {
	t.Helper()
	page, err := store.ReadChangeStream(t.Context(), after, nil)
	require.NoError(t, err)
	return page
}

func TestChangeStreamHubPushAndDeletes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	local, syncer, store := newUsageJournalFixture(t)
	other := testDB(t)
	second, err := New(ctx, testPGURL(t), syncer.schema, other, "second-machine", true, storage.PusherOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, second.Close()) })
	require.NoError(t, second.EnsureSchema(ctx))

	for _, id := range []string{"a", "b", "c"} {
		require.NoError(t, local.UpsertSession(ctx, db.Session{ID: id, Machine: "test-machine", Project: "sample", Agent: "codex"}))
	}
	result, err := syncer.Push(ctx, false, nil)
	require.NoError(t, err)
	require.Empty(t, result.Errors)
	start := readHubChanges(t, store, "")
	require.Len(t, start.Sessions, 3)

	require.NoError(t, local.DeleteSession(ctx, "c"))
	result, err = syncer.Push(ctx, true, nil)
	require.NoError(t, err)
	require.Empty(t, result.Errors)

	for _, stmt := range []string{
		"UPDATE sessions SET message_count=1 WHERE id='a'",
		"UPDATE sessions SET message_count=2, session_kind='headless', prompt_evidence_discarded=true, is_automated=true WHERE id='a'",
		"UPDATE sessions SET deleted_at=now() WHERE id='b'",
	} {
		_, err = syncer.pg.ExecContext(ctx, stmt)
		require.NoError(t, err)
	}
	old := "2025-01-01T12:00:00Z"
	require.NoError(t, other.UpsertSession(ctx, db.Session{ID: "d", Machine: "second-machine", Project: "sample", Agent: "claude", StartedAt: &old}))
	result, err = second.Push(ctx, false, nil)
	require.NoError(t, err)
	require.Empty(t, result.Errors)

	page := readHubChanges(t, store, start.To)
	assert.False(t, page.Reset)
	assert.Equal(t, start.To, page.From)
	assert.False(t, page.More)
	assert.Equal(t, []db.ChangeStreamMessage{}, page.Messages)
	require.Len(t, page.Sessions, 4)
	assert.Equal(t, db.ChangeStreamSession{SessionID: "c", Deleted: true}, page.Sessions[0])
	a := page.Sessions[1]
	assert.Equal(t, "a", a.SessionID)
	assert.Equal(t, 2, a.MessageCount)
	assert.Equal(t, "automated", a.Automation)
	assert.Nil(t, a.Models)
	assert.Nil(t, a.Project)
	assert.Nil(t, a.Usage)
	assert.Equal(t, db.ChangeStreamSession{SessionID: "b", Deleted: true}, page.Sessions[2])
	machine := "second-machine"
	assert.Equal(t, db.ChangeStreamSession{SessionID: "d", MachineID: &machine, Agent: "claude", Automation: "interactive", StartedAt: &old, LastActivityAt: &old}, page.Sessions[3])
	assert.Empty(t, readHubChanges(t, store, page.To).Sessions)
}

func TestChangeStreamHubPaging(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	_, syncer, store := newUsageJournalFixture(t)
	// Each insert shares a single commit stamp across a page boundary.
	for _, prefix := range []string{"base", "log"} {
		_, err := syncer.pg.ExecContext(ctx, `INSERT INTO sessions(id,machine,project,agent)
			SELECT $1::text || lpad(i::text,4,'0'),'machine','sample','codex'
			FROM generate_series(1,$2::int) i ORDER BY i DESC`, prefix, db.MaxSessionLimit+1)
		require.NoError(t, err)
		if prefix == "base" {
			_, err = syncer.pg.ExecContext(ctx, "DELETE FROM usage_session_changes WHERE session_id LIKE 'base%'")
			require.NoError(t, err)
		}
	}
	first := readHubChanges(t, store, "")
	require.True(t, first.Reset)
	require.True(t, first.More)
	require.Len(t, first.Sessions, db.MaxSessionLimit)
	second := readHubChanges(t, store, first.To)
	require.False(t, second.Reset)
	require.True(t, second.More)
	require.Len(t, second.Sessions, db.MaxSessionLimit)
	_, err := syncer.pg.ExecContext(ctx, `INSERT INTO sessions(id,machine,project,agent) VALUES('after','machine','sample','codex')`)
	require.NoError(t, err)
	last := readHubChanges(t, store, second.To)
	require.False(t, last.More)
	require.Len(t, last.Sessions, 3)
	all := append(first.Sessions, second.Sessions...)
	all = append(all, last.Sessions...)
	for i := range db.MaxSessionLimit + 1 {
		require.Equal(t, fmt.Sprintf("base%04d", i+1), all[i].SessionID)
		require.Equal(t, fmt.Sprintf("log%04d", i+1), all[db.MaxSessionLimit+1+i].SessionID)
	}
	assert.Equal(t, "after", last.Sessions[2].SessionID)
	assert.Empty(t, readHubChanges(t, store, last.To).Sessions)
}

func TestChangeStreamHubCommitOrder(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	_, syncer, store := newUsageJournalFixture(t)
	_, err := syncer.pg.ExecContext(ctx, `INSERT INTO sessions(id,machine,project,agent)
		VALUES('a','machine','sample','codex'),('b','machine','sample','codex')`)
	require.NoError(t, err)
	head, err := store.ReadChangeStreamHead(ctx)
	require.NoError(t, err)
	tx, err := syncer.pg.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	_, err = tx.ExecContext(ctx, "UPDATE sessions SET message_count=3 WHERE id='a'")
	require.NoError(t, err)
	_, err = store.pg.ExecContext(ctx, "UPDATE sessions SET message_count=4 WHERE id='b'")
	require.NoError(t, err)
	first := readHubChanges(t, store, head.Head)
	require.Len(t, first.Sessions, 1)
	assert.Equal(t, "b", first.Sessions[0].SessionID)
	require.NoError(t, tx.Commit())
	last := readHubChanges(t, store, first.To)
	require.Len(t, last.Sessions, 1)
	assert.Equal(t, "a", last.Sessions[0].SessionID)
}

func TestChangeStreamHubReset(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	local, _, other := newUsageJournalFixture(t)
	foreign, err := other.ReadChangeStreamHead(ctx)
	require.NoError(t, err)
	sqlite, err := local.ReadChangeStreamHead(ctx)
	require.NoError(t, err)
	_, syncer, store := newUsageJournalFixture(t)
	empty := readHubChanges(t, store, "")
	assert.False(t, empty.Reset, "an empty hub sends no changes event")
	assert.Empty(t, empty.Sessions)
	assert.NotEmpty(t, empty.To)
	require.NotEqual(t, foreign.DatabaseID, empty.DatabaseID)
	for _, cursor := range []string{foreign.Head, sqlite.Head, "invalid"} {
		page := readHubChanges(t, store, cursor)
		assert.True(t, page.Reset)
		assert.Empty(t, page.From)
		assert.Empty(t, page.Sessions)
		assert.False(t, readHubChanges(t, store, page.To).Reset)
	}
	_, err = syncer.pg.ExecContext(ctx, `ALTER TABLE usage_session_changes RENAME TO empty_old_usage_session_changes;
		CREATE TABLE usage_session_changes (LIKE empty_old_usage_session_changes INCLUDING ALL)`)
	require.NoError(t, err)
	recreated := readHubChanges(t, store, empty.To)
	assert.True(t, recreated.Reset)
	assert.Empty(t, recreated.From)
	assert.Empty(t, recreated.Sessions)
	assert.False(t, readHubChanges(t, store, recreated.To).Reset)
	_, err = syncer.pg.ExecContext(ctx, `DROP TABLE usage_session_changes;
		ALTER TABLE empty_old_usage_session_changes RENAME TO usage_session_changes`)
	require.NoError(t, err)
	_, err = syncer.pg.ExecContext(ctx, `INSERT INTO sessions(id,machine,project,agent)
		VALUES('before','machine','sample','codex'),('now','machine','sample','codex');
		DELETE FROM usage_session_changes WHERE session_id='before'`)
	require.NoError(t, err)
	head, err := store.ReadChangeStreamHead(ctx)
	require.NoError(t, err)
	assert.Empty(t, readHubChanges(t, store, head.Head).Sessions)
	checkReset := func(after string) {
		t.Helper()
		page := readHubChanges(t, store, after)
		assert.True(t, page.Reset)
		assert.Empty(t, page.From)
		require.Len(t, page.Sessions, 2)
		assert.Equal(t, "before", page.Sessions[0].SessionID)
		assert.Equal(t, "now", page.Sessions[1].SessionID)
		assert.Empty(t, readHubChanges(t, store, page.To).Sessions)
	}
	for _, cursor := range []string{foreign.Head, sqlite.Head, "invalid"} {
		checkReset(cursor)
	}
	_, err = syncer.pg.ExecContext(ctx, `UPDATE sync_metadata SET value=(value::bigint+1)::text WHERE key='usage_change_revision'`)
	require.NoError(t, err)
	future, err := store.ReadChangeStreamHead(ctx)
	require.NoError(t, err)
	_, err = syncer.pg.ExecContext(ctx, `UPDATE sync_metadata SET value=(value::bigint-1)::text WHERE key='usage_change_revision'`)
	require.NoError(t, err)
	checkReset(future.Head)
	_, err = syncer.pg.ExecContext(ctx, `ALTER TABLE usage_session_changes RENAME TO old_usage_session_changes;
		CREATE TABLE usage_session_changes (LIKE old_usage_session_changes INCLUDING ALL);
		INSERT INTO usage_session_changes SELECT * FROM old_usage_session_changes`)
	require.NoError(t, err)
	checkReset(head.Head)
}

func TestChangeStreamHubUnavailable(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	_, syncer, store := newUsageJournalFixture(t)
	checkUnavailable := func(s *Store) {
		t.Helper()
		_, err := s.ReadChangeStreamHead(ctx)
		assert.ErrorIs(t, err, db.ErrUsageSourceUnavailable)
		_, err = s.ReadChangeStream(ctx, "", nil)
		assert.ErrorIs(t, err, db.ErrUsageSourceUnavailable)
	}
	reader, err := NewStore(ctx, newUsageJournalRole(t, syncer, "GRANT SELECT ON sessions, sync_metadata TO ROLE"), syncer.schema, true)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close()) })
	checkUnavailable(reader)
	for _, grants := range []string{
		`GRANT SELECT ON sessions, sync_metadata TO ROLE; GRANT SELECT (session_id) ON usage_session_changes TO ROLE`,
		`GRANT SELECT ON usage_session_changes, sync_metadata TO ROLE; GRANT SELECT (id) ON sessions TO ROLE`,
	} {
		reader, err := NewStore(ctx, newUsageJournalRole(t, syncer, grants), syncer.schema, true)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, reader.Close()) })
		checkUnavailable(reader)
	}
	_, err = syncer.pg.ExecContext(ctx, "DROP TABLE usage_session_changes")
	require.NoError(t, err)
	checkUnavailable(store)
}
