//go:build pgtest

package postgres

import (
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
)

func recallFixture(t *testing.T, url string) (*Sync, *Store) {
	t.Helper()
	ctx := t.Context()
	pg, err := Open(ctx, url, pgPushTestSchema, true)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, pg.Close()) })
	require.NoError(t, EnsureSchema(ctx, pg, pgPushTestSchema))
	local, err := db.Open(ctx, filepath.Join(t.TempDir(), "local.db"))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, local.Close()) })
	store, err := NewStore(ctx, url, pgPushTestSchema, true)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close()) })
	return &Sync{pg: pg, local: local, machine: "station", schema: pgPushTestSchema}, store
}

func seedRecall(t *testing.T, local *db.DB, session, id string) {
	t.Helper()
	require.NoError(t, local.UpsertSession(t.Context(), db.Session{
		ID: session, Project: "orchard", Machine: "station", Agent: "codex",
	}))
	_, err := local.InsertRecallEntry(t.Context(), db.RecallEntry{
		ID: id, Type: "procedure", Scope: "project", Project: "orchard",
		Title: "Check inventory", Body: "Count apples before shipping.",
		SourceSessionID: session, Transferable: true, ProvenanceOK: true,
		Evidence: []db.RecallEvidence{{SessionID: session, Snippet: "Inspect crates"}},
	})
	require.NoError(t, err)
}

func TestPushRecallReads(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, store := recallFixture(t, testPGSchemaURL(t, pgPushTestSchema))
	seedRecall(t, s.local, "source", "apple")
	pushRecallFixture(t, s, false)
	entries, err := store.ListRecallEntries(ctx, db.RecallQuery{})
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "apple", entries[0].ID)
	require.Len(t, entries[0].Evidence, 1)
	assert.Equal(t, "Inspect crates", entries[0].Evidence[0].Snippet)
}

func TestPGRecallPushNULText(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, store := recallFixture(t, testPGSchemaURL(t, pgPushTestSchema))
	seedRecall(t, s.local, "source", "apple")
	editRecallFixture(t, s.local, `UPDATE recall_entries SET title=?, body=?, trigger=?, uncertainty=?,
		project=?, cwd=?, git_branch=?, agent=?, model=? WHERE id='apple'`,
		"a\x00b", "c\x00d", "e\x00f", "g\x00h", "i\x00j", "k\x00l", "m\x00n", "o\x00p", "q\x00r")
	editRecallFixture(t, s.local, `UPDATE recall_evidence SET snippet=? WHERE entry_id='apple'`, "s\x00t")
	pushRecallFixture(t, s, false)
	entry, err := store.GetRecallEntry(ctx, "apple")
	require.NoError(t, err)
	require.NotNil(t, entry)
	assert.Equal(t, []string{"ab", "cd", "ef", "gh", "ij", "kl", "mn", "op", "qr"},
		[]string{entry.Title, entry.Body, entry.Trigger, entry.Uncertainty, entry.Project, entry.CWD, entry.GitBranch, entry.Agent, entry.Model})
	require.Len(t, entry.Evidence, 1)
	assert.Equal(t, "st", entry.Evidence[0].Snippet)
	editRecallFixture(t, s.local, `UPDATE recall_evidence SET tool_use_id=? WHERE entry_id='apple'`, "tool\x00id")
	_, err = s.Push(ctx, false, nil)
	require.Error(t, err)
	entry, err = store.GetRecallEntry(ctx, "apple")
	require.NoError(t, err)
	require.NotNil(t, entry)
	require.Len(t, entry.Evidence, 1)
	assert.Empty(t, entry.Evidence[0].ToolUseID)
}

func pushRecallFixture(t *testing.T, s *Sync, full bool) {
	t.Helper()
	result, err := s.Push(t.Context(), full, nil)
	require.NoError(t, err)
	require.Zero(t, result.Errors)
}

func editRecallFixture(t *testing.T, local *db.DB, query string, args ...any) {
	t.Helper()
	raw, err := sql.Open("sqlite3", local.Path()+"?_foreign_keys=on")
	require.NoError(t, err)
	defer raw.Close()
	_, err = raw.ExecContext(t.Context(), query, args...)
	require.NoError(t, err)
}

func TestPGRecallParity(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, store := recallFixture(t, testPGSchemaURL(t, pgPushTestSchema))
	seedRecall(t, s.local, "a", "apple")
	seedRecall(t, s.local, "b", "berry")
	seedRecall(t, s.local, "c", "cherry")
	_, err := s.local.ReviewRecallEntry(ctx, "apple", db.RecallReviewApprove)
	require.NoError(t, err)
	_, err = s.local.ReviewRecallEntry(ctx, "cherry", db.RecallReviewArchive)
	require.NoError(t, err)
	editRecallFixture(t, s.local, `
		UPDATE recall_entries SET title='Packing fruit',body='Buy pineapples',agent='codex',
			confidence=0.75,cwd='/orchard',git_branch='red',source_episode_id='episode',
			source_run_id='run',extractor_method='model',model='example' WHERE id='berry';
		UPDATE recall_evidence SET snippet='Label boxes',message_end_ordinal=3,
			message_start_source_uuid='first',message_end_source_uuid='last',
			content_digest='digest',tool_use_id='tool' WHERE entry_id='berry';
		UPDATE recall_entries SET updated_at='2026-08-01T10:00:00.000Z'`)
	pushRecallFixture(t, s, false)
	for name, reader := range map[string]db.Store{"archive": s.local, "hub": store} {
		t.Run(name, func(t *testing.T) {
			for _, tc := range []struct {
				q    db.RecallQuery
				want []string
			}{
				{db.RecallQuery{Limit: 1, ProbeNext: true}, []string{"apple", "berry"}},
				{db.RecallQuery{TrustedOnly: true}, []string{"apple"}},
				{db.RecallQuery{ReviewState: "unreviewed_auto"}, []string{"berry"}},
				{db.RecallQuery{Status: "archived"}, []string{"cherry"}},
				{db.RecallQuery{UpdatedSince: "2026-08-01T10:00:00Z"}, []string{"cherry", "berry", "apple"}},
				{db.RecallQuery{CursorUpdatedAt: "2026-08-01T10:00:00.000Z", CursorID: "apple"}, []string{"berry"}},
				{db.RecallQuery{CreatedSince: "2025-01-01T00:00:00Z", CursorUpdatedAt: "2026-08-01T10:00:00.000Z", CursorID: "berry"}, []string{"apple"}},
				{db.RecallQuery{Project: " orchard ", Agent: "codex", GitBranch: "red", CWD: "/orchard", SourceRunID: "run", SourceEpisodeID: "episode"}, []string{"berry"}},
			} {
				got, err := reader.ListRecallEntries(ctx, tc.q)
				require.NoError(t, err)
				var ids []string
				for _, m := range got {
					ids = append(ids, m.ID)
				}
				assert.Equal(t, tc.want, ids)
			}
			for text, id := range map[string]string{"apples": "apple", "crates": "apple", "boxes": "berry", "codex": "berry"} {
				page, err := reader.QueryRecallEntries(ctx, db.RecallQuery{Text: text})
				require.NoError(t, err)
				require.Len(t, page.RecallEntries, 1, text)
				assert.Equal(t, id, page.RecallEntries[0].ID)
				assert.Positive(t, page.RecallEntries[0].Score)
			}
			page, err := reader.QueryRecallEntries(ctx, db.RecallQuery{Text: "august 2026"})
			require.NoError(t, err)
			require.Len(t, page.RecallEntries, 2)
			// Both updates fall in August. Only berry has a confidence bonus.
			assert.Equal(t, "berry", page.RecallEntries[0].ID)
			assert.Positive(t, page.RecallEntries[0].ScoreBreakdown.ConfidenceBonus)
			assert.Equal(t, "apple", page.RecallEntries[1].ID)
			assert.Positive(t, page.RecallEntries[1].ScoreBreakdown.TemporalBoost)
			page, err = reader.QueryRecallEntries(ctx, db.RecallQuery{Text: "boxes", TrustedOnly: true})
			require.NoError(t, err)
			assert.Empty(t, page.RecallEntries)
			missing, err := reader.GetRecallEntry(ctx, "absent")
			require.NoError(t, err)
			assert.Nil(t, missing)
			_, err = reader.QueryRecallEntries(ctx, db.RecallQuery{TrustedOnly: true, Status: "archived"})
			assert.ErrorIs(t, err, db.ErrInvalidRecallQuery)
		})
	}
	want, err := s.local.GetRecallEntry(ctx, "berry")
	require.NoError(t, err)
	got, err := store.GetRecallEntry(ctx, "berry")
	require.NoError(t, err)
	assert.Equal(t, want, got)
	for _, mode := range []string{"vector", "hybrid"} {
		_, err := store.QueryRecallEntries(ctx, db.RecallQuery{Text: "fruit", Mode: mode})
		assert.ErrorIs(t, err, db.ErrSemanticUnavailable)
	}
	_, err = store.ReviewRecallEntry(ctx, "berry", db.RecallReviewApprove)
	assert.ErrorIs(t, err, db.ErrReadOnly)
	_, err = store.RecordRecallQueryEvent(ctx, db.RecallQueryEvent{})
	assert.ErrorIs(t, err, db.ErrReadOnly)
}

func TestPGRecallPushChanges(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, store := recallFixture(t, testPGSchemaURL(t, pgPushTestSchema))
	seedRecall(t, s.local, "a", "apple")
	seedRecall(t, s.local, "a", "pear")
	pushRecallFixture(t, s, false)
	// A dependent row detects delete-and-reinsert even when the ID is reused.
	_, err := s.pg.ExecContext(ctx, `
		CREATE TABLE dependents(entry_id TEXT REFERENCES recall_entries(id) ON DELETE CASCADE);
		INSERT INTO dependents VALUES ('apple');
		UPDATE recall_entries SET title='damaged' WHERE id='apple'`)
	require.NoError(t, err)
	pushRecallFixture(t, s, false)
	entry, err := store.GetRecallEntry(ctx, "apple")
	require.NoError(t, err)
	require.NotNil(t, entry)
	assert.Equal(t, "damaged", entry.Title)
	pushRecallFixture(t, s, true)
	entry, err = store.GetRecallEntry(ctx, "apple")
	require.NoError(t, err)
	require.NotNil(t, entry)
	assert.Equal(t, "Check inventory", entry.Title)

	_, err = s.local.ReviewRecallEntry(ctx, "pear", db.RecallReviewApprove)
	require.NoError(t, err)
	pushRecallFixture(t, s, false)
	trusted, err := store.ListRecallEntries(ctx, db.RecallQuery{TrustedOnly: true})
	require.NoError(t, err)
	require.Len(t, trusted, 1)
	assert.Equal(t, "pear", trusted[0].ID)
	editRecallFixture(t, s.local, "UPDATE recall_evidence SET snippet='Repack crates' WHERE entry_id='apple'")
	pushRecallFixture(t, s, false)
	entry, err = store.GetRecallEntry(ctx, "apple")
	require.NoError(t, err)
	require.NotNil(t, entry)
	require.Len(t, entry.Evidence, 1)
	assert.Equal(t, "Repack crates", entry.Evidence[0].Snippet)
	var count int
	require.NoError(t, s.pg.QueryRowContext(ctx, "SELECT count(*) FROM dependents").Scan(&count))
	assert.Equal(t, 1, count)
	for _, id := range []string{"pear", "apple"} {
		editRecallFixture(t, s.local, "DELETE FROM recall_entries WHERE id=?", id)
		pushRecallFixture(t, s, false)
		removed, err := store.GetRecallEntry(ctx, id)
		require.NoError(t, err)
		assert.Nil(t, removed)
	}
	require.NoError(t, s.pg.QueryRowContext(ctx, "SELECT count(*) FROM recall_push_state").Scan(&count))
	assert.Zero(t, count)
}

func TestPGRecallOwnership(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, store := recallFixture(t, testPGSchemaURL(t, pgPushTestSchema))
	seedRecall(t, s.local, "old", "shared")
	seedRecall(t, s.local, "dest", "apple")
	pushRecallFixture(t, s, false)
	editRecallFixture(t, s.local, `
		UPDATE recall_entries SET source_session_id='dest' WHERE id='shared';
		UPDATE recall_evidence SET session_id='dest' WHERE entry_id='shared';
		UPDATE recall_entries SET title='Changed' WHERE id='apple'`)
	_, err := s.pg.ExecContext(ctx, "UPDATE sessions SET owner_marker='foreign' WHERE id='old'")
	require.NoError(t, err)
	_, err = s.Push(ctx, false, nil)
	require.ErrorContains(t, err, "shared")
	entries, err := store.ListRecallEntries(ctx, db.RecallQuery{SourceSessionID: "dest"})
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "Check inventory", entries[0].Title, "the failed session rolled back")
	_, err = s.pg.ExecContext(ctx, "UPDATE sessions SET owner_marker=(SELECT owner_marker FROM sessions WHERE id='dest') WHERE id='old'")
	require.NoError(t, err)
	pushRecallFixture(t, s, false)
	entry, err := store.GetRecallEntry(ctx, "shared")
	require.NoError(t, err)
	require.NotNil(t, entry)
	assert.Equal(t, "dest", entry.SourceSessionID)
	require.Len(t, entry.Evidence, 1)
	assert.Equal(t, "dest", entry.Evidence[0].SessionID)

	_, err = s.local.ReviewRecallEntry(ctx, "apple", db.RecallReviewApprove)
	require.NoError(t, err)
	seedRecall(t, s.local, "missing", "absent")
	require.NoError(t, s.pushRecall(ctx, false, map[string]struct{}{"dest": {}}))
	_, err = s.pg.ExecContext(ctx, "UPDATE sessions SET owner_marker='foreign' WHERE id='dest'")
	require.NoError(t, err)
	require.NoError(t, s.pushRecall(ctx, true, nil))
	entry, err = store.GetRecallEntry(ctx, "apple")
	require.NoError(t, err)
	require.NotNil(t, entry)
	assert.Equal(t, "unreviewed_auto", entry.ReviewState)
	absent, err := store.GetRecallEntry(ctx, "absent")
	require.NoError(t, err)
	assert.Nil(t, absent)
}

func TestPGRecallCrossOwnerClash(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	url := testPGSchemaURL(t, pgPushTestSchema)
	first, store := recallFixture(t, url)
	seedRecall(t, first.local, "source", "shared")
	pushRecallFixture(t, first, false)

	second, _ := recallFixture(t, url)
	second.machine = "second"
	seedRecall(t, second.local, "conflict", "shared")
	seedRecall(t, second.local, "conflict", "apple")
	seedRecall(t, second.local, "independent", "berry")
	_, err := second.Push(ctx, false, nil)
	require.ErrorContains(t, err, "shared")
	original, err := store.GetRecallEntry(ctx, "shared")
	require.NoError(t, err)
	require.NotNil(t, original)
	assert.Equal(t, "source", original.SourceSessionID)
	rolledBack, err := store.GetRecallEntry(ctx, "apple")
	require.NoError(t, err)
	assert.Nil(t, rolledBack)
	other, err := store.GetRecallEntry(ctx, "berry")
	require.NoError(t, err)
	require.NotNil(t, other)
	assert.Equal(t, "independent", other.SourceSessionID)
}

func TestPGRecallProjectScope(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, store := recallFixture(t, testPGSchemaURL(t, pgPushTestSchema))
	seedRecall(t, s.local, "source", "apple")
	pushRecallFixture(t, s, false)
	s.projects = []string{"orchard"}
	editRecallFixture(t, s.local, "UPDATE sessions SET project='elsewhere' WHERE id='source'")
	_, err := s.local.ReviewRecallEntry(ctx, "apple", db.RecallReviewApprove)
	require.NoError(t, err)
	for _, remove := range []bool{false, true} {
		if remove {
			editRecallFixture(t, s.local, "DELETE FROM recall_entries WHERE id='apple'")
		}
		require.NoError(t, s.pushRecall(ctx, true, nil))
		entry, err := store.GetRecallEntry(ctx, "apple")
		require.NoError(t, err)
		require.NotNil(t, entry)
		assert.Equal(t, "unreviewed_auto", entry.ReviewState)
	}
}

func TestPGRecallUsageOnly(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, store := recallFixture(t, testPGSchemaURL(t, pgPushTestSchema))
	for _, id := range []string{"owned", "removed", "foreign"} {
		seedRecall(t, s.local, id, id)
	}
	pushRecallFixture(t, s, false)
	_, err := s.pg.ExecContext(ctx, "UPDATE sessions SET owner_marker='foreign' WHERE id='foreign'")
	require.NoError(t, err)
	s.local.SetArchiveContent(config.ArchiveContentUsage)
	// Stop at the session transaction, before the separate Recall phase.
	session, err := s.local.GetSession(ctx, "owned")
	require.NoError(t, err)
	require.NotNil(t, session)
	marker, err := s.pushMarkerID(ctx)
	require.NoError(t, err)
	tx, err := s.pg.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, s.pushSession(ctx, tx, *session, marker, nil))
	require.NoError(t, tx.Commit())
	check := func(want int) {
		t.Helper()
		for _, table := range []string{"recall_entries", "recall_evidence", "recall_push_state"} {
			var count int
			require.NoError(t, s.pg.QueryRowContext(ctx, "SELECT count(*) FROM "+table).Scan(&count))
			assert.Equal(t, want, count, table)
		}
	}
	check(2)
	for _, id := range []string{"removed", "foreign"} {
		require.NoError(t, s.local.DeleteSession(ctx, id))
	}
	pushRecallFixture(t, s, false)
	check(1)
	entry, err := store.GetRecallEntry(ctx, "foreign")
	require.NoError(t, err)
	assert.NotNil(t, entry)
}

func TestPGRecallSchemaUpgrade(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, store := recallFixture(t, testPGURL(t))
	require.True(t, pushSchemaCurrent(ctx, s.pg))
	for _, table := range []string{"recall_evidence", "recall_entries", "recall_push_state"} {
		_, err := s.pg.ExecContext(ctx, "DROP TABLE "+table+" CASCADE")
		require.NoError(t, err)
		assert.False(t, pushSchemaCurrent(ctx, s.pg), table)
		require.NoError(t, EnsureSchema(ctx, s.pg, pgPushTestSchema))
	}
	_, err := s.pg.ExecContext(ctx, "DROP TABLE recall_evidence,recall_entries,recall_push_state")
	require.NoError(t, err)
	store.DetectRecallAvailability(ctx)
	assert.False(t, store.ServesRecallReads())
	seedRecall(t, s.local, "source", "apple")
	pushRecallFixture(t, s, false)
	assert.True(t, pushSchemaCurrent(ctx, s.pg))
	assert.False(t, store.ServesRecallReads())
	store.DetectRecallAvailability(ctx)
	assert.True(t, store.ServesRecallReads())
	entry, err := store.GetRecallEntry(ctx, "apple")
	require.NoError(t, err)
	assert.NotNil(t, entry)
}

func TestPGRecallHostedReadOnly(t *testing.T) {
	t.Parallel()
	_, store := recallFixture(t, testPGSchemaURL(t, pgPushTestSchema))
	hosted := &HostedStore{physical: store}
	_, err := hosted.ListRecallEntries(t.Context(), db.RecallQuery{})
	assert.ErrorIs(t, err, db.ErrReadOnly)
	_, err = hosted.GetRecallEntry(t.Context(), "entry")
	assert.ErrorIs(t, err, db.ErrReadOnly)
	_, err = hosted.QueryRecallEntries(t.Context(), db.RecallQuery{Text: "fruit"})
	assert.ErrorIs(t, err, db.ErrReadOnly)
}
