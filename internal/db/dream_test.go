package db

import (
	"database/sql"
	"encoding/json/v2"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/dream"
)

func TestDreamInputs(t *testing.T) {
	t.Parallel()
	d, ctx := testDB(t), t.Context()
	loc, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	const date = "2026-03-08"
	start, end, err := FrictionDayBounds(date, loc)
	require.NoError(t, err)
	require.Equal(t, 23*time.Hour, end.Sub(start))
	for _, machine := range []string{"a", "b"} {
		require.NoError(t, d.SetSyncState(ctx, MachineLabelKeyPrefix+machine, "desk"))
	}
	require.NoError(t, d.SetSyncState(ctx, artifactLocalInstallationStateKey, "a"))
	require.NoError(t, d.SetSyncState(ctx, MachineAliasKeyPrefix+"former", "a"))
	require.NoError(t, d.SetSyncState(ctx, MachineOriginKeyPrefix+"b", "a"))
	_, err = d.getWriter().Exec(ctx, `
 INSERT INTO sessions(id, machine, project, started_at, ended_at, deleted_at, session_name, first_message) VALUES
 ('a1','a','build','2026-03-08T05:00:00Z',NULL,NULL,'PRIVATE prompt-derived name','PRIVATE first message'),
 ('a2','a','build','2026-03-01T00:00:00Z','2026-03-08T23:59:59-04:00',NULL,NULL,'PRIVATE fallback'),
 ('next','a','build','2026-03-08T05:00:00Z','2026-03-09T04:00:00Z',NULL,NULL,NULL),
 ('past','a','build','2026-03-08T04:59:59Z',NULL,NULL,NULL,NULL),
 ('gone','a','build','2026-03-08T07:00:00Z',NULL,'2026-03-08T08:00:00Z',NULL,NULL),
 ('b1','b','build','2026-03-08T06:00:00Z',NULL,NULL,'PRIVATE b',NULL);
 UPDATE sessions SET display_name='Build rules' WHERE id='a1';
 UPDATE sessions SET session_name='PRIVATE prompt-derived name' WHERE id='a2';
 INSERT INTO messages(session_id,ordinal,role,content,is_compact_boundary) VALUES
 ('a1',2,'user','PRIVATE transcript',0), ('a1',9,'system','PRIVATE summary',1),
 ('a1',6,'tool','PRIVATE tool output',0);
 INSERT INTO recall_entries(id,source_session_id,type,scope,title,body,status,provenance_ok) VALUES
 ('one','a1','decision','project','Pin compiler','Use a stable toolchain','accepted',1),
 ('two','b1','decision','project','PRIVATE b','PRIVATE','accepted',1),
 ('three','a1','decision','project','PRIVATE old','PRIVATE','archived',1),
 ('four','a1','decision','project','PRIVATE invalid','PRIVATE','accepted',0);`)
	require.NoError(t, err)
	const frictionDate = "2026-03-07" // a1 started March 7 in Los Angeles.
	digest := testDigest(frictionDate, 1)
	digest.Timezone = "America/Los_Angeles"
	digest.SnapshotJSON = []byte(`{"signals":[
 {"subject_id":"a1","subject_kind":"session","kind":"error","detector":"error","text":"PRIVATE shared","evidence":"PRIVATE","ordinal":6},
 {"subject_id":"a1","subject_kind":"session","kind":"error","detector":"error","text":"PRIVATE shared","ordinal":7},
 {"subject_id":"b1","subject_kind":"session","kind":"error","detector":"error","text":"PRIVATE shared","ordinal":8},
 {"subject_id":"a2","subject_kind":"session","kind":"pattern","detector":"pattern.retry_loop","ordinal":4},
 {"subject_id":"a1","subject_kind":"diagnostic","kind":"diagnostic","text":"PRIVATE global"}
 ]}`)
	require.NoError(t, d.SaveFrictionDigest(ctx, digest, []FrictionDigestSubject{
		{SubjectID: "a1", SubjectKind: "session", Date: frictionDate}, {SubjectID: "b1", SubjectKind: "session", Date: frictionDate},
	}, nil))
	for _, selector := range []string{"a", "former", "local"} {
		machine, err := d.DreamMachine(ctx, selector)
		require.NoError(t, err)
		assert.Equal(t, "a", machine)
		got, err := d.DreamCandidates(ctx, machine, start, end)
		require.NoError(t, err)
		require.Len(t, got, 4)
		assert.Equal(t, "session:a1", got[0].ID)
		assert.Equal(t, "build", got[0].Project)
		assert.Contains(t, got[0].Text, "Build rules")
		assert.Equal(t, []int{9}, got[0].Ordinals)
		assert.Equal(t, "friction", got[1].Kind)
		assert.Equal(t, "error (occurrences in session=2, matching project sessions=1)", got[1].Text)
		assert.Equal(t, []int{6, 7}, got[1].Ordinals)
		assert.Equal(t, "recall:one", got[2].ID)
		assert.Contains(t, got[2].Text, "Use a stable toolchain")
		assert.Equal(t, "session:a2", got[3].ID)
		raw, err := json.Marshal(got)
		require.NoError(t, err)
		assert.NotContains(t, string(raw), "PRIVATE")
	}
}

func TestDreamPreservation(t *testing.T) {
	t.Parallel()
	d, ctx := testDB(t), t.Context()
	_, err := d.DreamDigest(ctx, "a", "")
	require.ErrorIs(t, err, sql.ErrNoRows)
	first := dream.Digest{Date: "2026-09-13", Machine: "a", Timezone: "UTC", BuiltAt: time.Date(2026, 9, 14, 0, 0, 0, 0, time.UTC),
		Findings: []dream.Finding{{Candidate: dream.Candidate{ID: "session:one", Text: "frozen"}, Decision: "promoted", Durable: new(0.9)}}}
	require.NoError(t, d.SaveDreamDigest(ctx, first))
	duplicate := first
	duplicate.Findings = nil
	require.NoError(t, d.SaveDreamDigest(ctx, duplicate))
	duplicate.Machine = "b"
	require.NoError(t, d.SaveDreamDigest(ctx, duplicate))
	duplicate.Machine = "a"
	duplicate.Date = "2026-09-11"
	require.NoError(t, d.SaveDreamDigest(ctx, duplicate))
	dst := testDB(t)
	require.NoError(t, dst.CopyFrictionStateFrom(ctx, d.Path()))
	got, err := dst.DreamDigest(ctx, "a", "")
	require.NoError(t, err)
	assert.Equal(t, first, got)
	idle, err := dst.DreamDigest(ctx, "b", first.Date)
	require.NoError(t, err)
	assert.Equal(t, []dream.Finding{}, idle.Findings)
	prev, err := dst.PreviousDreamDigest(ctx, "a", first.Date)
	require.NoError(t, err)
	assert.Equal(t, "2026-09-11", prev.Date)
	_, err = dst.PreviousDreamDigest(ctx, "b", first.Date)
	require.ErrorIs(t, err, sql.ErrNoRows)
	dst.SetArchiveContent(config.ArchiveContentUsage)
	require.ErrorIs(t, dst.SaveDreamDigest(ctx, first), ErrArchiveContentExcluded)
	_, err = dst.DreamCandidates(ctx, "a", first.BuiltAt, first.BuiltAt.AddDate(0, 0, 1))
	require.ErrorIs(t, err, ErrArchiveContentExcluded)
}

func TestDreamPreMigrationArchive(t *testing.T) {
	t.Parallel()
	old, dst, ctx := testDB(t), testDB(t), t.Context()
	seedFrictionSession(t, old, "pre-migration", "2026-09-01T02:00:00Z", "", nil)
	_, err := old.getWriter().Exec(ctx, `DROP TRIGGER dream_session_delete;
    DROP TRIGGER dream_session_exclude;
    DROP TRIGGER dream_recall_delete;
    DROP TRIGGER dream_recall_retract;
    DROP TABLE dream_digest_sources;
    DROP TABLE dream_digests;`)
	require.NoError(t, err)
	require.NoError(t, dst.CopyFrictionStateFrom(ctx, old.Path()))
	_, err = dst.DreamDigest(ctx, "a", "")
	require.ErrorIs(t, err, sql.ErrNoRows)
	path := old.Path()
	require.NoError(t, old.Close())
	upgraded, err := OpenIsolated(ctx, path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, upgraded.Close()) })
	_, err = upgraded.DreamDigest(ctx, "a", "")
	require.ErrorIs(t, err, sql.ErrNoRows)
	session, err := upgraded.GetSession(ctx, "pre-migration")
	require.NoError(t, err)
	require.NotNil(t, session)
}

func TestDreamMachineAdoption(t *testing.T) {
	t.Parallel()
	d, ctx := testDB(t), t.Context()
	const identity = "0123456789abcdef0123456789abcdef"
	before := dream.Digest{Machine: "former", Date: "2026-03-07", Timezone: "UTC",
		BuiltAt: time.Date(2026, 3, 8, 0, 0, 0, 0, time.UTC), Findings: []dream.Finding{{Candidate: dream.Candidate{ID: "session:adopted", Text: "original evidence"}}}}
	require.NoError(t, d.SaveDreamDigest(ctx, before))
	require.NoError(t, d.AdoptMachineIdentity(ctx, identity, []string{"former"}))
	for _, key := range []string{"local", "former", identity} {
		got, err := d.DreamDigest(ctx, key, before.Date)
		require.NoError(t, err)
		assert.Equal(t, identity, got.Machine)
		assert.Equal(t, before.Findings, got.Findings)
	}
	// Multiple owners overlap on one day. The combined identity must not
	// inherit any one of their incomplete results.
	for _, machine := range []string{"second", "third", "unrelated"} {
		before.Machine = machine
		require.NoError(t, d.SaveDreamDigest(ctx, before))
	}
	older := before
	older.Machine = "second"
	older.Date = "2026-03-06"
	require.NoError(t, d.SaveDreamDigest(ctx, older))
	require.NoError(t, d.AdoptMachineIdentity(ctx, identity, []string{"second", "third"}))
	_, err := d.DreamDigest(ctx, identity, before.Date)
	require.ErrorIs(t, err, sql.ErrNoRows)
	got, err := d.DreamDigest(ctx, "second", "")
	require.NoError(t, err)
	assert.Equal(t, identity, got.Machine)
	assert.Equal(t, older.Date, got.Date)
	other, err := d.DreamDigest(ctx, "unrelated", before.Date)
	require.NoError(t, err)
	assert.Equal(t, before, other)
}

func TestDreamCandidateBounds(t *testing.T) {
	t.Parallel()
	d, ctx := testDB(t), t.Context()
	_, err := d.getWriter().Exec(ctx, `
 INSERT INTO sessions(id,machine,project,started_at,display_name)
 VALUES ('seed','desk','build','2026-03-05T13:00:00Z',?);
 WITH RECURSIVE entries(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM entries WHERE i<110)
 INSERT INTO recall_entries(id,source_session_id,type,scope,title,body,provenance_ok)
 SELECT printf('r%03d',i),'seed','decision','project','Pin compiler','Use a stable toolchain',1 FROM entries;`, strings.Repeat("雪", 2200))
	require.NoError(t, err)
	start := time.Date(2026, 3, 5, 0, 0, 0, 0, time.UTC)
	got, err := d.DreamCandidates(ctx, "desk", start, start.AddDate(0, 0, 1))
	require.NoError(t, err)
	require.Len(t, got, 101)
	assert.Equal(t, 2000, utf8.RuneCountInString(got[0].Text))
	assert.True(t, strings.HasSuffix(got[0].Text, "…"))
	assert.Equal(t, "recall:r100", got[100].ID)
}

func TestDreamSourceRemoval(t *testing.T) {
	t.Parallel()
	for _, action := range []string{"purge", "exclude", "archive", "revoke", "remove"} {
		t.Run(action, func(t *testing.T) {
			t.Parallel()
			d, ctx := testDB(t), t.Context()
			seedFrictionSession(t, d, "src", "2026-03-07T14:30:00Z", "", nil)
			_, err := d.getWriter().Exec(ctx, `INSERT INTO recall_entries
    (id,source_session_id,type,scope,title,body,provenance_ok)
    VALUES ('remember','src','decision','project','Choice','Removed content',1)`)
			require.NoError(t, err)
			c := dream.Candidate{ID: "recall:remember", Kind: "recall", SessionID: "src", Text: "Choice\nRemoved content"}
			if action == "purge" || action == "exclude" {
				c = dream.Candidate{ID: "session:src", Kind: "session", SessionID: "src", Text: "old title"}
			}
			day := dream.Digest{Machine: "machine-a", Date: "2026-03-07", Timezone: "UTC", Findings: []dream.Finding{{Candidate: c, Decision: "promoted"}}}
			require.NoError(t, d.SaveDreamDigest(ctx, day))
			seedFrictionSession(t, d, "compared", "2026-03-08T14:30:00Z", "", nil)
			require.NoError(t, d.SaveDreamDigest(ctx, dream.Digest{
				Machine: "machine-a", Date: "2026-03-08", Timezone: "UTC",
				Findings: []dream.Finding{{Candidate: dream.Candidate{SessionID: "compared", ID: "session:compared", Kind: "session"}, ComparedID: c.ID}},
			}))
			other := dream.Digest{Machine: "machine-a", Date: "2026-03-06", Timezone: "UTC"}
			require.NoError(t, d.SaveDreamDigest(ctx, other))
			switch action {
			case "purge":
				err = d.DeleteSession(ctx, "src")
			case "exclude":
				_, err = d.DeleteParserExcludedSessions(ctx, []string{"src"})
			case "archive":
				_, err = d.ReviewRecallEntry(ctx, "remember", RecallReviewArchive)
			case "revoke":
				_, err = d.getWriter().Exec(ctx, "UPDATE recall_entries SET provenance_ok=0 WHERE id='remember'")
			case "remove":
				_, err = d.getWriter().Exec(ctx, "DELETE FROM recall_entries WHERE id='remember'")
			}
			require.NoError(t, err)
			_, err = d.DreamDigest(ctx, day.Machine, day.Date)
			require.ErrorIs(t, err, sql.ErrNoRows)
			prior, err := d.PreviousDreamDigest(ctx, day.Machine, "2026-03-09")
			require.NoError(t, err)
			assert.Equal(t, other.Date, prior.Date)
			require.Error(t, d.SaveDreamDigest(ctx, day), "a provider reply racing deletion cannot restore removed text")
		})
	}
}

func TestDreamDetachedCopy(t *testing.T) {
	t.Parallel()
	d, ctx := testDB(t), t.Context()
	day := dream.Digest{Machine: "local", Date: "2026-03-07", Timezone: "UTC"}
	require.NoError(t, d.SaveDreamDigest(ctx, day))
	require.NoError(t, d.ClearHostSources(ctx))
	_, err := d.DreamDigest(ctx, "local", day.Date)
	require.ErrorIs(t, err, sql.ErrNoRows)
}
