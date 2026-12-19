//go:build pgtest

package postgres

import (
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dream"
)

func TestDreamPush(t *testing.T) {
	t.Parallel()
	pusher, local, pg, ctx := newSessionProvenancePushSync(t, pgPushTestSchema)
	store := &Store{pg: pg}
	digest := dream.Digest{Machine: "local", Date: "2026-12-15", Timezone: "UTC", BuiltAt: time.Date(2026, 12, 16, 1, 0, 0, 0, time.UTC),
		Findings: []dream.Finding{
			{Candidate: dream.Candidate{ID: "session:one", Project: "sample", Text: "build rules"}},
			{Candidate: dream.Candidate{ID: "session:two", Project: "other", Text: "excluded notes"}},
		}}
	require.NoError(t, local.SaveDreamDigest(ctx, digest))
	require.NoError(t, local.UpsertSession(ctx, db.Session{ID: "one", Project: "sample", Machine: "local", Agent: "claude"}))
	_, err := pusher.Push(ctx, false, nil)
	require.NoError(t, err)
	got, err := store.DreamDigest(ctx, "workstation", "")
	require.NoError(t, err)
	assert.Equal(t, "workstation", got.Machine)
	require.Len(t, got.Findings, 2)
	assert.Equal(t, "build rules", got.Findings[0].Candidate.Text)
	_, err = store.DreamDigest(ctx, "local", "")
	require.ErrorIs(t, err, sql.ErrNoRows)

	// A new digest must reach the mirror on an otherwise idle push.
	digest.Date = "2026-12-16"
	require.NoError(t, local.SaveDreamDigest(ctx, digest))
	for range 2 {
		_, err = pusher.Push(ctx, false, nil)
		require.NoError(t, err)
	}
	got, err = store.DreamDigest(ctx, "workstation", "")
	require.NoError(t, err)
	assert.Equal(t, "2026-12-16", got.Date)
	got, err = store.DreamDigest(ctx, "workstation", "2026-12-15")
	require.NoError(t, err)
	assert.Equal(t, "2026-12-15", got.Date)

	// Distinct archives can publish the same machine and date. Never
	// silently choose one, even when the caller requested the latest.
	_, err = pg.ExecContext(ctx, `INSERT INTO dream_digests
 (source_archive_id,machine,date,timezone,built_at,snapshot_json,revision)
 SELECT 'foreign', machine,date,timezone,built_at,snapshot_json,revision FROM dream_digests WHERE date='2026-12-16'`)
	require.NoError(t, err)
	for _, date := range []string{"", "2026-12-16"} {
		_, err = store.DreamDigest(ctx, "workstation", date)
		require.ErrorContains(t, err, "ambiguous")
	}
	filtered := &Sync{pg: pg, local: local, machine: "workstation", schema: pgPushTestSchema, schemaDone: true, projects: []string{"sample"}}
	_, err = filtered.Push(ctx, false, nil)
	require.NoError(t, err)
	_, err = store.DreamDigest(ctx, "workstation", "2026-12-15")
	require.ErrorIs(t, err, sql.ErrNoRows)
	var count int
	require.NoError(t, pg.QueryRowContext(ctx, "SELECT count(*) FROM dream_digests").Scan(&count))
	assert.Equal(t, 1, count)
	var remaining string
	require.NoError(t, pg.QueryRowContext(ctx, "SELECT source_archive_id FROM dream_digests").Scan(&remaining))
	assert.Equal(t, "foreign", remaining)
	_, err = local.DreamDigest(ctx, "local", digest.Date)
	require.NoError(t, err)
}

func TestDreamPushReconcilesRemovedDays(t *testing.T) {
	t.Parallel()
	pusher, local, pg, ctx := newSessionProvenancePushSync(t, pgPushTestSchema)
	store := &Store{pg: pg}
	require.NoError(t, local.UpsertSession(ctx, db.Session{ID: "src", Machine: "local", Project: "sample", Agent: "claude"}))
	day := dream.Digest{Machine: "local", Date: "2026-03-07", Timezone: "UTC", BuiltAt: time.Date(2026, 3, 8, 1, 0, 0, 0, time.UTC),
		Findings: []dream.Finding{{Candidate: dream.Candidate{ID: "session:src", SessionID: "src", Kind: "session", Text: "private title"}}}}
	for _, date := range []string{"2026-03-07", "2026-03-08"} {
		day.Date = date
		require.NoError(t, local.SaveDreamDigest(ctx, day))
	}
	_, err := pusher.Push(ctx, false, nil)
	require.NoError(t, err)
	got, err := store.DreamDigest(ctx, "workstation", "")
	require.NoError(t, err)
	require.Len(t, got.Findings, 1)
	require.NoError(t, local.DeleteSession(ctx, "src"))
	day.Findings = []dream.Finding{}
	require.NoError(t, local.SaveDreamDigest(ctx, day))
	_, err = pusher.Push(ctx, false, nil)
	require.NoError(t, err)
	_, err = store.DreamDigest(ctx, "workstation", "2026-03-07")
	require.ErrorIs(t, err, sql.ErrNoRows)
	got, err = store.DreamDigest(ctx, "workstation", "2026-03-08")
	require.NoError(t, err)
	assert.Empty(t, got.Findings)

	const adopted = "0123456789abcdef0123456789abcdef"
	_, err = local.EnsureInstallationIdentity(ctx, adopted)
	require.NoError(t, err)
	_, err = pusher.Push(ctx, false, nil)
	require.NoError(t, err)
	_, err = store.DreamDigest(ctx, "workstation", "")
	require.ErrorIs(t, err, sql.ErrNoRows)
	moved, err := store.DreamDigest(ctx, adopted, "")
	require.NoError(t, err)
	assert.Equal(t, "2026-03-08", moved.Date)
}

func TestDreamPushRejectsAmbiguousLocalAlias(t *testing.T) {
	t.Parallel()
	pusher, local, _, ctx := newSessionProvenancePushSync(t, pgPushTestSchema)
	for _, machine := range []string{"local", "workstation"} {
		require.NoError(t, local.SaveDreamDigest(ctx, dream.Digest{
			Machine: machine, Date: "2026-03-05", Timezone: "UTC", BuiltAt: time.Date(2026, 3, 6, 1, 0, 0, 0, time.UTC),
		}))
	}
	_, err := pusher.Push(ctx, false, nil)
	require.ErrorContains(t, err, "ambiguous mirrored dream identity")
}
