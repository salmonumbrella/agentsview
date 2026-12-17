package db

import (
	"encoding/base64"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRecallHistorySecretFindingScrubsImmediately(t *testing.T) {
	d := testDB(t)
	ctx := t.Context()
	seedRecallRemoval(t, d)
	require.NoError(t, d.ReplaceSessionSecretFindings(ctx, "source", nil, 1, "rules-v1"))
	page, err := d.ListRecallChanges(ctx, RecallHistoryQuery{})
	require.NoError(t, err)
	for _, change := range page.Changes {
		assert.Empty(t, change.PreviousTitle)
		assert.Empty(t, change.PreviousBody)
		detail, err := d.GetRecallRun(ctx, change.RunID, RecallHistoryQuery{})
		require.NoError(t, err)
		for _, item := range detail.Changes {
			assert.Empty(t, item.PreviousTitle)
			assert.Empty(t, item.PreviousBody)
		}
	}
}

func TestRecallHistoryBulkTrash(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		name := "commit"
		if rollback {
			name = "rollback"
		}
		t.Run(name, func(t *testing.T) {
			d := testDB(t)
			ctx := t.Context()
			_, err := d.EnsureExtractGeneration(ctx, ExtractGeneration{
				Fingerprint: "gen", Model: "m", Segmenter: "turns-v1",
			})
			require.NoError(t, err)
			for _, session := range []string{"first", "second", "untouched"} {
				seedCoveredExtractSession(t, d, session, "gen")
				_, err := d.InsertExtractedRecallEntries(ctx, []RecallEntry{{
					ID: session + "-old", SourceSessionID: session, SourceRunID: "gen",
					Type: "fact", ReviewState: "unreviewed_auto", Status: "accepted",
					Title: session + " title", Body: session + " body",
				}})
				require.NoError(t, err)
				_, err = d.UpsertExtractProgress(ctx, ExtractProgressUpsert{
					SessionID: session, Fingerprint: "gen", ContentDigest: "changed",
					UnitsTotal: 1, StampedAt: time.Now(),
				})
				require.NoError(t, err)
				seedServableExtractEntry(t, d, "gen", session, session+"-new")
			}
			if rollback {
				_, err = d.getWriter().Exec(ctx, `CREATE TRIGGER fail_bulk_trash
					AFTER UPDATE OF deleted_at ON sessions WHEN NEW.id = 'second'
					BEGIN SELECT RAISE(ABORT, 'forced failure'); END`)
				require.NoError(t, err)
			}
			count, err := d.SoftDeleteSessions(ctx, []string{"first", "second"})
			if rollback {
				require.ErrorContains(t, err, "forced failure")
				assert.Zero(t, count)
			} else {
				require.NoError(t, err)
				assert.Equal(t, 2, count)
			}
			for _, session := range []string{"first", "second", "untouched"} {
				trashed := !rollback && session != "untouched"
				var title, body string
				require.NoError(t, d.getReader().QueryRow(ctx, `SELECT previous_title, previous_body
					FROM recall_changes WHERE entry_id = ? AND kind = 'removed'`, session+"-old").Scan(&title, &body))
				if trashed {
					assert.Empty(t, title)
					assert.Empty(t, body)
				} else {
					assert.Equal(t, session+" title", title)
					assert.Equal(t, session+" body", body)
				}
				var tombstones int
				require.NoError(t, d.getReader().QueryRow(ctx, `SELECT count(*) FROM recall_changes
					WHERE session_id = ? AND entry_id = ? AND kind = 'trashed'
					AND reason = 'privacy-retraction' AND previous_title = '' AND previous_body = ''
					AND replaced_by = ''`, session, session+"-new").Scan(&tombstones))
				if trashed {
					assert.Equal(t, 1, tombstones)
				} else {
					assert.Zero(t, tombstones)
				}
				var deleted bool
				require.NoError(t, d.getReader().QueryRow(ctx, `SELECT deleted_at IS NOT NULL FROM sessions WHERE id = ?`, session).Scan(&deleted))
				assert.Equal(t, trashed, deleted)
			}
			var total int
			require.NoError(t, d.getReader().QueryRow(ctx, `SELECT count(*) FROM recall_changes WHERE kind = 'trashed'`).Scan(&total))
			if rollback {
				assert.Zero(t, total)
			} else {
				assert.Equal(t, 2, total)
				page, err := d.ListRecallChanges(ctx, RecallHistoryQuery{})
				require.NoError(t, err)
				var tombstone RecallChange
				for _, change := range page.Changes {
					if change.EntryID == "first-new" && change.Kind == "trashed" {
						tombstone = change
					}
				}
				require.NotZero(t, tombstone.ID)
				detail, err := d.GetRecallRun(ctx, tombstone.RunID, RecallHistoryQuery{})
				require.NoError(t, err)
				require.Equal(t, 1, detail.Run.Total)
				assert.Zero(t, detail.Run.Removed)
				_, err = d.RestoreSession(ctx, "first")
				require.NoError(t, err)
				page, err = d.ListRecallChanges(ctx, RecallHistoryQuery{})
				require.NoError(t, err)
				var restored RecallChange
				for _, change := range page.Changes {
					if change.ID == tombstone.ID {
						restored = change
					}
				}
				assert.Equal(t, tombstone.ID, restored.ID)
				assert.Equal(t, "current", restored.State)
			}
		})
	}
}

func TestRecallHistoryCursorRejections(t *testing.T) {
	ctx := t.Context()
	d := testDB(t)
	seedRecallRemoval(t, d)
	page, err := d.ListRecallChanges(ctx, RecallHistoryQuery{Limit: 1})
	require.NoError(t, err)
	require.NotEmpty(t, page.NextCursor)
	other := testDB(t)
	_, err = other.getWriter().Exec(ctx, `UPDATE archive_metadata SET value = ? WHERE key = ?`, "other-database", archiveMetadataDatabaseIDKey)
	require.NoError(t, err)
	data, err := base64.RawURLEncoding.DecodeString(page.NextCursor)
	require.NoError(t, err)
	cases := []struct {
		name     string
		database *DB
		cursor   string
	}{
		{"unknown member", d, base64.RawURLEncoding.EncodeToString(append(data[:len(data)-1], []byte(`,"extra":true}`)...))},
		{"other database", other, page.NextCursor},
		{"bad version", d, base64.RawURLEncoding.EncodeToString([]byte(strings.Replace(string(data), `"Version":1`, `"Version":2`, 1)))},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.database.ListRecallChanges(ctx, RecallHistoryQuery{Limit: 1, Cursor: tc.cursor})
			require.ErrorIs(t, err, ErrInvalidRecallQuery)
		})
	}
}

func seedRecallRemoval(t *testing.T, d *DB) {
	t.Helper()
	ctx := t.Context()
	_, err := d.EnsureExtractGeneration(ctx, ExtractGeneration{
		Fingerprint: "gen", Model: "m", Segmenter: "turns-v1",
	})
	require.NoError(t, err)
	seedCoveredExtractSession(t, d, "source", "gen")
	_, err = d.InsertExtractedRecallEntries(ctx, []RecallEntry{{
		ID: "old", SourceSessionID: "source", SourceRunID: "gen",
		Type: "fact", ReviewState: "unreviewed_auto", Status: "accepted",
		Title: "private title", Body: "private body",
	}})
	require.NoError(t, err)
	_, err = d.UpsertExtractProgress(ctx, ExtractProgressUpsert{
		SessionID: "source", Fingerprint: "gen", ContentDigest: "changed",
		UnitsTotal: 1, StampedAt: time.Now(),
	})
	require.NoError(t, err)
}

func TestRecallHistoryRetractions(t *testing.T) {
	for _, path := range []string{"discard", "reconcile", "activate", "remap", "trash"} {
		t.Run(path, func(t *testing.T) {
			ctx := t.Context()
			d := testDB(t)
			seedRecallRemoval(t, d)
			seedServableExtractEntry(t, d, "gen", "source", "new")
			switch path {
			case "discard":
				failure := ExtractFailure{SessionID: "source", Fingerprint: "gen", ExpectedDigest: "stale", Reopen: true}
				require.ErrorIs(t, d.DiscardExtractedSessionOutput(ctx, failure), ErrStaleExtractProgress)
				before, err := d.ListRecallChanges(ctx, RecallHistoryQuery{})
				require.NoError(t, err)
				require.Len(t, before.Changes, 3)
				assert.Equal(t, "private title", before.Changes[1].PreviousTitle)
				failure.ExpectedDigest = "changed"
				failure.SecretMatch = true
				require.NoError(t, d.DiscardExtractedSessionOutput(ctx, failure))
			case "activate":
				seedCoveredExtractSession(t, d, "kept", "gen")
				seedServableExtractEntry(t, d, "gen", "kept", "current")
				require.NoError(t, d.ReplaceSessionSecretFindings(ctx, "source", nil, 1, "rules-v1"))
				require.NoError(t, d.ActivateExtractGeneration(ctx, "gen", []string{"rules-v1"}, time.Now()))
			case "remap":
				prefix := t.TempDir()
				cwd := filepath.Join(prefix, "feature")
				d.SetExtractProjectFilter(nil, []string{"excluded"})
				_, err := d.CreateWorktreeProjectMapping(ctx, WorktreeProjectMapping{Machine: defaultMachine, PathPrefix: prefix, Project: "excluded", Enabled: true})
				require.NoError(t, err)
				_, err = d.getWriter().Exec(ctx, "UPDATE sessions SET cwd=? WHERE id='source'", cwd)
				require.NoError(t, err)
				moved, err := d.ApplyWorktreeProjectMappingToSessionFromSync(ctx, defaultMachine, "source", cwd, "proj")
				require.NoError(t, err)
				require.True(t, moved)
			case "trash", "reconcile":
				if path == "trash" {
					_, err := d.SoftDeleteSessions(ctx, []string{"source"})
					require.NoError(t, err)
				} else {
					d.SetExtractProjectFilter(nil, []string{"proj"})
				}
				_, n, err := d.ReconcileIneligibleExtractSessions(ctx, time.Time{})
				require.NoError(t, err)
				require.Equal(t, 1, n)
			}
			page, err := d.ListRecallChanges(ctx, RecallHistoryQuery{})
			require.NoError(t, err)
			require.GreaterOrEqual(t, len(page.Changes), 4)
			assert.Equal(t, "transcript-changed", page.Changes[1].Reason)
			var last RecallChange
			for _, change := range page.Changes {
				if change.EntryID == "new" && change.Kind == "removed" {
					last = change
				}
			}
			assert.Equal(t, "new", last.EntryID)
			assert.Equal(t, "removed", last.Kind)
			if path == "remap" || path == "reconcile" {
				assert.Equal(t, "ineligible", last.Reason)
			} else {
				assert.Equal(t, "privacy-retraction", last.Reason)
			}
			assert.Equal(t, "unavailable", last.State)
			for _, c := range page.Changes {
				if path != "activate" {
					assert.Empty(t, c.PreviousTitle)
					assert.Empty(t, c.PreviousBody)
				}
				detail, err := d.GetRecallRun(ctx, c.RunID, RecallHistoryQuery{})
				require.NoError(t, err)
				require.NotNil(t, detail)
				assert.Contains(t, detail.Changes, c)
			}
		})
	}
}

func TestRecallHistoryReviewAndPaging(t *testing.T) {
	ctx := t.Context()
	d := testDB(t)
	seedExtractSession(t, d, "s")
	entry := RecallEntry{ID: "a", SourceSessionID: "s", Type: "fact", ReviewState: "unreviewed_auto", ProvenanceOK: true, Title: "old title", Body: "old body"}
	_, err := d.InsertRecallEntry(ctx, entry)
	require.NoError(t, err)
	_, err = d.ReviewRecallEntry(ctx, "a", RecallReviewApprove)
	require.NoError(t, err)
	entry.ID = "b"
	_, err = d.SupersedeRecallEntry(ctx, "a", entry)
	require.NoError(t, err)
	_, err = d.ReviewRecallEntry(ctx, "b", RecallReviewArchive)
	require.NoError(t, err)
	_, err = d.getWriter().Exec(ctx, `UPDATE recall_changes SET changed_at='2026-01-01T00:00:00.000Z';
	UPDATE recall_runs SET started_at='2026-01-01T00:00:00.000Z'`)
	require.NoError(t, err)
	q := RecallHistoryQuery{Limit: 2, Since: "2026-01-01T00:00:00Z"}
	var all []RecallChange
	for range 3 {
		page, err := d.ListRecallChanges(ctx, q)
		require.NoError(t, err)
		all = append(all, page.Changes...)
		q.Cursor = page.NextCursor
	}
	require.Empty(t, q.Cursor)
	require.Len(t, all, 5)
	assert.Equal(t, "superseded", all[0].State)
	assert.Equal(t, all[3].RunID, all[0].SupersededByRun)
	assert.Equal(t, "reviewed", all[1].Kind)
	assert.Empty(t, all[1].Reason)
	assert.Equal(t, "created", all[2].Kind)
	assert.Equal(t, "current", all[2].State)
	assert.Equal(t, "superseded", all[3].Kind)
	assert.Equal(t, "knowledge-update", all[3].Reason)
	assert.Equal(t, "old title", all[3].PreviousTitle)
	assert.Equal(t, "old body", all[3].PreviousBody)
	assert.Equal(t, "b", all[3].ReplacedBy)
	assert.Equal(t, "owner-rejected", all[4].Reason)
	runs, err := d.ListRecallRuns(ctx, q)
	require.NoError(t, err)
	require.Len(t, runs.Runs, 2)
	assert.Equal(t, 1, runs.Runs[0].Reviewed)
	assert.Equal(t, 1, runs.Runs[1].Created)
	assert.Equal(t, 1, runs.Runs[1].Superseded)
	q.Cursor = runs.NextCursor
	next, err := d.ListRecallRuns(ctx, q)
	require.NoError(t, err)
	require.Len(t, next.Runs, 2)
	assert.Equal(t, all[1].RunID, next.Runs[0].ID)
	assert.Empty(t, next.NextCursor)
	q = RecallHistoryQuery{Limit: 1}
	detail, err := d.GetRecallRun(ctx, all[3].RunID, q)
	require.NoError(t, err)
	require.NotNil(t, detail)
	assert.Equal(t, []RecallChange{all[2]}, detail.Changes)
	q.Cursor = detail.NextCursor
	detail, err = d.GetRecallRun(ctx, all[3].RunID, q)
	require.NoError(t, err)
	require.NotNil(t, detail)
	assert.Equal(t, []RecallChange{all[3]}, detail.Changes)
	assert.Empty(t, detail.NextCursor)
}

func TestRecallHistoryImportLifecycle(t *testing.T) {
	const line = `{"candidate_id":"keeper","type":"fact","scope":"project","title":"Title","body":"Body","session_id":"s","project":"example","agent":"codex","label":"correct","transferable":true,"provenance_ok":true,"evidence":{"ordinal_start":1,"ordinal_end":1}}`
	t.Run("dry run", func(t *testing.T) {
		d := testDB(t)
		ctx := t.Context()
		seedExtractSession(t, d, "s")
		_, err := d.ImportAcceptedRecallEntriesJSONLWithOptions(ctx, strings.NewReader(line), RecallImportOptions{DryRun: true})
		require.NoError(t, err)
		runs, err := d.ListRecallRuns(ctx, RecallHistoryQuery{})
		require.NoError(t, err)
		assert.Empty(t, runs.Runs)
	})
	t.Run("failed import", func(t *testing.T) {
		d := testDB(t)
		ctx := t.Context()
		seedExtractSession(t, d, "s")
		_, err := d.ImportAcceptedRecallEntriesJSONL(ctx, strings.NewReader(line+"\n{"))
		require.ErrorContains(t, err, "line 2")
		runs, err := d.ListRecallRuns(ctx, RecallHistoryQuery{})
		require.NoError(t, err)
		require.Len(t, runs.Runs, 1)
		assert.Equal(t, "import", runs.Runs[0].Kind)
		assert.Equal(t, "failed", runs.Runs[0].Status)
		assert.Equal(t, 1, runs.Runs[0].Created)
		assert.NotEmpty(t, runs.Runs[0].FinishedAt)
	})
	t.Run("interrupt", func(t *testing.T) {
		d := testDB(t)
		ctx := t.Context()
		_, _, err := d.StartRecallRun(ctx, "extract", "gen")
		require.NoError(t, err)
		require.NoError(t, d.InterruptRecallRuns(ctx))
		runs, err := d.ListRecallRuns(ctx, RecallHistoryQuery{})
		require.NoError(t, err)
		require.Len(t, runs.Runs, 1)
		assert.Equal(t, "interrupted", runs.Runs[0].Status)
	})
}

func TestRecallHistoryResyncAndRetention(t *testing.T) {
	for _, scenario := range []string{"resync", "retention", "trash cascade"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			srcPath := filepath.Join(t.TempDir(), "source.db")
			src, err := Open(ctx, srcPath)
			require.NoError(t, err)
			t.Cleanup(func() { src.Close() })
			seedRecallRemoval(t, src)
			// Re-extraction can reuse the same positional ID. Keep only its new origin.
			seedServableExtractEntry(t, src, "gen", "source", "old")
			seedExtractSession(t, src, "excluded")
			seedServableExtractEntry(t, src, "gen", "excluded", "gone")
			dst := testDB(t)
			seedExtractSession(t, dst, "source")
			require.NoError(t, dst.CopyRecallEntriesFrom(ctx, srcPath))

			page, err := dst.ListRecallChanges(ctx, RecallHistoryQuery{})
			require.NoError(t, err)
			require.Len(t, page.Changes, 3)
			switch scenario {
			case "resync":
				assert.Equal(t, "private body", page.Changes[1].PreviousBody)
			case "retention":
				latestID := page.Changes[2].ID
				require.NoError(t, dst.PruneRecallHistory(ctx, time.Now().Add(time.Hour)))
				page, err = dst.ListRecallChanges(ctx, RecallHistoryQuery{})
				require.NoError(t, err)
				require.Len(t, page.Changes, 1)
				assert.Equal(t, latestID, page.Changes[0].ID)
				assert.Equal(t, "created", page.Changes[0].Kind)
				runs, err := dst.ListRecallRuns(ctx, RecallHistoryQuery{})
				require.NoError(t, err)
				require.Len(t, runs.Runs, 1)
				assert.Equal(t, page.Changes[0].RunID, runs.Runs[0].ID)
			case "trash cascade":
				require.NoError(t, dst.SoftDeleteSession(ctx, "source"))
				_, err = dst.EmptyTrash(ctx)
				require.NoError(t, err)
				page, err = dst.ListRecallChanges(ctx, RecallHistoryQuery{})
				require.NoError(t, err)
				assert.Empty(t, page.Changes)
			}
		})
	}
}

func TestRecallHistoryBulkRemoval(t *testing.T) {
	for _, scenario := range []string{"capture", "scrub without live entries", "prune multiple batches"} {
		t.Run(scenario, func(t *testing.T) {
			d := testDB(t)
			ctx := t.Context()
			seedRecallRemoval(t, d)
			count := 2
			if scenario == "prune multiple batches" {
				// Cross the 500-row prune batch boundary.
				count = 501
			}
			entries := make([]RecallEntry, count)
			for i := range entries {
				entries[i] = RecallEntry{
					ID: fmt.Sprintf("fact-%d", i), SourceSessionID: "source", SourceRunID: "gen",
					ReviewState: "unreviewed_auto", Type: "fact", Body: "synthetic example",
				}
			}
			_, err := d.InsertExtractedRecallEntries(ctx, entries)
			require.NoError(t, err)
			_, err = d.UpsertExtractProgress(ctx, ExtractProgressUpsert{
				SessionID: "source", Fingerprint: "gen", ContentDigest: "again", UnitsTotal: 1, StampedAt: time.Now(),
			})
			require.NoError(t, err)
			runs, err := d.ListRecallRuns(ctx, RecallHistoryQuery{})
			require.NoError(t, err)
			require.Len(t, runs.Runs, 4)
			assert.Equal(t, len(entries), runs.Runs[0].Removed)
			assert.Equal(t, len(entries), runs.Runs[1].Created)
			if scenario == "capture" {
				return
			}
			if scenario == "prune multiple batches" {
				require.NoError(t, d.PruneRecallHistory(ctx, time.Now().Add(time.Hour)))
				runs, err = d.ListRecallRuns(ctx, RecallHistoryQuery{})
				require.NoError(t, err)
				assert.Empty(t, runs.Runs)
				return
			}
			// Reconciliation must scrub every old snapshot even with no entries left.
			d.SetExtractProjectFilter(nil, []string{"proj"})
			_, n, err := d.ReconcileIneligibleExtractSessions(ctx, time.Time{})
			require.NoError(t, err)
			require.Zero(t, n)
			var snapshots int
			require.NoError(t, d.getReader().QueryRow(ctx, `
		SELECT count(*) FROM recall_changes
		WHERE previous_title != '' OR previous_body != ''`).Scan(&snapshots))
			assert.Zero(t, snapshots)
		})
	}
}

func TestRecallHistorySyncBatch(t *testing.T) {
	d := testDB(t)
	ctx := t.Context()
	var writes []SessionBatchWrite
	for _, id := range []string{"first", "second"} {
		seedRecallEvidenceWindow(t, d, id, 10, id, "")
		insertVerifiedRecallSelection(t, d, "entry-"+id, id, 10, 11, []string{"tool-a"})
		messages, err := d.GetAllMessages(ctx, id)
		require.NoError(t, err)
		messages[0].Content = "A different example"
		messages[0].ContentLength = len(messages[0].Content)
		session, err := d.GetSession(ctx, id)
		require.NoError(t, err)
		require.NotNil(t, session)
		writes = append(writes, SessionBatchWrite{Session: *session, Messages: messages, ReplaceMessages: true})
	}
	result, err := d.WriteSessionBatch(writes)
	require.NoError(t, err)
	require.Equal(t, 2, result.WrittenSessions)
	runs, err := d.ListRecallRuns(ctx, RecallHistoryQuery{})
	require.NoError(t, err)
	require.Len(t, runs.Runs, 3)
	run := runs.Runs[0]
	assert.Equal(t, "sync", run.Kind)
	assert.Equal(t, 2, run.Revoked)
	detail, err := d.GetRecallRun(ctx, run.ID, RecallHistoryQuery{})
	require.NoError(t, err)
	require.NotNil(t, detail)
	require.Len(t, detail.Changes, 2)
	assert.Equal(t, "entry-first", detail.Changes[0].EntryID)
	assert.Equal(t, "entry-second", detail.Changes[1].EntryID)
	assert.Equal(t, "evidence-unsupported", detail.Changes[1].Reason)
}

func TestRecallHistorySecretReset(t *testing.T) {
	d := testDB(t)
	ctx := t.Context()
	seedRecallRemoval(t, d)
	seedServableExtractEntry(t, d, "gen", "source", "new")
	_, err := d.UpsertExtractProgress(ctx, ExtractProgressUpsert{
		SessionID: "source", Fingerprint: "gen", ContentDigest: "sensitive", SecretMatch: true,
		UnitsTotal: 2, StampedAt: time.Now(),
	})
	require.NoError(t, err)
	// A shutdown can prevent the subsequent guarded discard.
	page, err := d.ListRecallChanges(ctx, RecallHistoryQuery{})
	require.NoError(t, err)
	require.Len(t, page.Changes, 4)
	assert.Equal(t, "transcript-changed", page.Changes[1].Reason)
	assert.Equal(t, "privacy-retraction", page.Changes[3].Reason)
	for _, c := range page.Changes {
		assert.Empty(t, c.PreviousTitle)
		assert.Empty(t, c.PreviousBody)
	}
}

func TestRecallHistoryDiscardCauses(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		excluded                   bool
		reason, oldTitle, newTitle string
	}{
		{"transient", false, "ineligible", "private title", "t"},
		{"project", true, "ineligible", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := testDB(t)
			ctx := t.Context()
			seedRecallRemoval(t, d)
			seedServableExtractEntry(t, d, "gen", "source", "new")
			if tc.excluded {
				d.SetExtractProjectFilter(nil, []string{"proj"})
			}
			require.NoError(t, d.DiscardExtractedSessionOutput(ctx, ExtractFailure{SessionID: "source", Fingerprint: "gen", ExpectedDigest: "changed", Reopen: true}))
			page, err := d.ListRecallChanges(ctx, RecallHistoryQuery{})
			require.NoError(t, err)
			require.Len(t, page.Changes, 4)
			assert.Equal(t, tc.oldTitle, page.Changes[1].PreviousTitle)
			assert.Equal(t, tc.reason, page.Changes[3].Reason)
			assert.Equal(t, tc.newTitle, page.Changes[3].PreviousTitle)
		})
	}
}

func TestRecallHistoryReusedEntryID(t *testing.T) {
	d := testDB(t)
	ctx := t.Context()
	seedRecallRemoval(t, d)
	seedServableExtractEntry(t, d, "gen", "source", "old")
	page, err := d.ListRecallChanges(ctx, RecallHistoryQuery{})
	require.NoError(t, err)
	require.Len(t, page.Changes, 3)
	assert.Equal(t, "unavailable", page.Changes[0].State)
	assert.Equal(t, "unavailable", page.Changes[1].State)
	assert.Equal(t, "current", page.Changes[2].State)
}

func TestRecallHistoryStaleSecretDiscardScrubsSnapshots(t *testing.T) {
	d := testDB(t)
	ctx := t.Context()
	seedRecallRemoval(t, d)
	seedServableExtractEntry(t, d, "gen", "source", "new")
	err := d.DiscardExtractedSessionOutput(ctx, ExtractFailure{SessionID: "source", Fingerprint: "gen", ExpectedDigest: "stale", Reopen: true, SecretMatch: true})
	require.ErrorIs(t, err, ErrStaleExtractProgress)
	page, err := d.ListRecallChanges(ctx, RecallHistoryQuery{})
	require.NoError(t, err)
	for _, change := range page.Changes {
		assert.Empty(t, change.PreviousTitle)
		assert.Empty(t, change.PreviousBody)
	}
	entry, err := d.GetRecallEntry(ctx, "new")
	require.NoError(t, err)
	require.NotNil(t, entry)
}
