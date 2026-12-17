//go:build pgtest

package postgres

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	kitvec "go.kenn.io/kit/vector"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/storage"
	"go.kenn.io/agentsview/internal/vector"
)

type recallUnits struct{ *db.DB }

func (r recallUnits) ScanEmbeddableUnits(ctx context.Context, since string, _ bool, _ []string, _ int, fn func(db.EmbeddableUnit) error) (string, error) {
	return r.ScanRecallEmbeddingUnits(ctx, since, fn)
}

type recallPushFixture struct {
	fakeVectorSource
	pending bool
}

func (f *recallPushFixture) BeginRecallExport(ctx context.Context, _ *db.DB) (storage.VectorExport, storage.VectorGenerationInfo, error) {
	if f.pending {
		return nil, f.gen, nil
	}
	return &fakeVectorExport{source: &f.fakeVectorSource, gen: f.gen}, f.gen, nil
}

func installRecallSearcher(t *testing.T, store *Store, gen storage.VectorGenerationInfo, lag int, encode storage.VectorQueryEncoder) db.RecallVectorSearcher {
	t.Helper()
	searcher, reason, err := (Backend{}).OpenRecallVectorSearcher(t.Context(), store, gen, lag, encode)
	require.NoError(t, err)
	require.Empty(t, reason)
	require.NotNil(t, searcher)
	store.SetRecallVectorSearcher(searcher)
	return searcher
}

func recallVectorFixture(t *testing.T, url string) (*Sync, *Store) {
	t.Helper()
	s, store := recallFixture(t, url)
	unavailable, err := ensureVectorBaseSchemaPG(t.Context(), s.pg)
	require.NoError(t, err)
	if unavailable != "" {
		t.Skip(unavailable)
	}
	return s, store
}

func TestPGRecallHybridVectorLeg(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, store := recallVectorFixture(t, testPGSchemaURL(t, pgPushTestSchema))
	seedRecall(t, s.local, "source", "apple")
	ix, err := vector.OpenSpec(ctx, filepath.Join(t.TempDir(), "vectors.db"), vector.RecallIndexSpec(), false, 4000)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, ix.Close()) })
	rev, err := s.local.RecallCorpusRevision(ctx)
	require.NoError(t, err)
	gen := kitvec.Generation{Model: "fruit", Dimensions: 3, Params: map[string]string{
		"doc_unit_scheme": "recall_entry_v2", vector.CorpusFingerprintParam: "orchard",
	}}
	_, err = ix.Build(ctx, recallUnits{s.local}, func(context.Context, []string) ([][]float32, error) {
		return [][]float32{{1, 0, 0}}, nil
	}, gen, vector.BuildOptions{CorpusRevision: rev})
	require.NoError(t, err)
	exp, ok, err := ix.BeginExport(ctx, nil)
	require.NoError(t, err)
	require.True(t, ok)
	defer exp.Close()
	docs, hash, err := exp.SessionDocs(ctx, "apple")
	require.NoError(t, err)
	require.Len(t, docs, 1)
	require.Len(t, docs[0].Chunks, 1)
	src := &recallPushFixture{fakeVectorSource: fakeVectorSource{
		gen:    storage.VectorGenerationInfo{Fingerprint: gen.Fingerprint(), Model: gen.Model, Dimension: gen.Dimensions, Params: gen.Params, CorpusRevision: exp.Generation().CorpusRevision},
		hashes: map[string]string{"apple": hash},
		docs:   map[string][]storage.VectorPushDoc{"apple": {vdoc("apple", docs[0].DocKey, 0, "", "", docs[0].Chunks[0].Embedding)}},
	}}
	s.vectorSource = src
	pushRecallFixture(t, s, false)
	installRecallSearcher(t, store, src.gen, 0, fixedEncoder([]float32{1, 0, 0}))
	page, err := store.QueryRecallEntries(ctx, db.RecallQuery{Text: "warehouse", Mode: db.RecallQueryModeHybrid})
	require.NoError(t, err)
	require.Len(t, page.RecallEntries, 1)
	assert.Equal(t, "apple", page.RecallEntries[0].ID)
	assert.Contains(t, page.RecallEntries[0].MatchReasons, "semantic")
	// A message generation can have a physically identical key.
	// Evicting messages must not reach into Recall chunk tables.
	msg := recipeSource("messages", nil)
	msg.docs["source"] = []storage.VectorPushDoc{vdoc("source", docs[0].DocKey, 0, "", "", []float32{1, 0, 0, 0})}
	msg.hashes = map[string]string{"source": "msg"}
	s.vectorSource = msg
	pushRecallFixture(t, s, false)
	require.Equal(t, 1, countRows(t, s.pg, "SELECT count(*) FROM vector_documents"))
	msg.hashes = nil
	pushRecallFixture(t, s, false)
	require.Zero(t, countRows(t, s.pg, "SELECT count(*) FROM vector_documents"))
	page, err = store.QueryRecallEntries(ctx, db.RecallQuery{Text: "warehouse", Mode: "vector"})
	require.NoError(t, err)
	require.Len(t, page.RecallEntries, 1)
	assert.Equal(t, "apple", page.RecallEntries[0].ID)
}

func recallStation(t *testing.T, url, name, id string, embedding []float32) (*Sync, *Store, *recallPushFixture) {
	t.Helper()
	s, store := recallVectorFixture(t, url)
	s.machine = name
	seedRecall(t, s.local, name+"-source", id)
	rev, err := s.local.RecallCorpusRevision(t.Context())
	require.NoError(t, err)
	src := &recallPushFixture{fakeVectorSource: fakeVectorSource{
		gen: storage.VectorGenerationInfo{Fingerprint: "fruit-v1", Model: "fruit", Dimension: 3, CorpusRevision: rev,
			Params: map[string]string{"doc_unit_scheme": "recall_entry_v2", vector.CorpusFingerprintParam: "orchard"}},
		hashes: map[string]string{id: "hash-" + id},
		docs:   map[string][]storage.VectorPushDoc{id: {vdoc(id, "doc-"+id, 0, "", "", embedding)}},
	}}
	s.vectorSource = src
	return s, store, src
}

// StaleRecallFixture exposes a pushed index to the external HTTP client test.
func StaleRecallFixture(t *testing.T) *Store {
	t.Helper()
	s, store, src := recallStation(t, testPGSchemaURL(t, pgPushTestSchema), "west", "apple", []float32{1, 0, 0})
	pushRecallFixture(t, s, false)
	s.vectorSource = nil
	editRecallFixture(t, s.local, "UPDATE recall_entries SET title='Check crates'")
	editRecallFixture(t, s.local, "UPDATE recall_entries SET title='Pack crates'")
	pushRecallFixture(t, s, false)
	installRecallSearcher(t, store, src.gen, 1, fixedEncoder([]float32{1, 0, 0}))
	return store
}

func TestPGRecallVectorFreshness(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	url := testPGSchemaURL(t, pgPushTestSchema)
	a, store, src := recallStation(t, url, "north", "apple", []float32{1, 0, 0})
	b, _, second := recallStation(t, url, "south", "pear", []float32{0, 1, 0})
	pushRecallFixture(t, a, false)
	encode := fixedEncoder([]float32{1, 0, 0})
	installRecallSearcher(t, store, src.gen, 1, encode)
	query := func(mode string) (db.RecallPage, error) {
		return store.QueryRecallEntries(ctx, db.RecallQuery{Text: "warehouse", Mode: mode})
	}
	checkBoth := func() {
		t.Helper()
		for _, mode := range []string{"vector", "hybrid"} {
			page, err := query(mode)
			require.NoError(t, err)
			require.Len(t, page.RecallEntries, 2)
			assert.Equal(t, "apple", page.RecallEntries[0].ID)
			assert.Equal(t, "pear", page.RecallEntries[1].ID)
			assert.Contains(t, page.RecallEntries[1].MatchReasons, "semantic")
		}
	}
	checkStale := func(reasons ...string) {
		t.Helper()
		for _, mode := range []string{"vector", "hybrid"} {
			page, err := store.QueryRecallEntries(ctx, db.RecallQuery{Text: "inventory", Mode: mode, SourceSessionID: "north-source"})
			require.ErrorIs(t, err, db.ErrSemanticUnavailable)
			assert.Empty(t, page.RecallEntries)
			for _, reason := range reasons {
				assert.ErrorContains(t, err, reason)
			}
			assert.NotContains(t, err.Error(), "|")
		}
	}
	b.vectorSource = nil
	pushRecallFixture(t, b, false)
	for _, mode := range []string{"vector", "hybrid"} {
		page, err := query(mode)
		require.NoError(t, err)
		assert.Equal(t, []string{"south"}, page.ExcludedWorkstations)
		filtered, err := store.QueryRecallEntries(ctx, db.RecallQuery{Text: "warehouse", Mode: mode, SourceSessionID: "north-source"})
		require.NoError(t, err)
		assert.Empty(t, filtered.ExcludedWorkstations)
	}
	// An unrelated model must remain lexical-only, even when it has an export.
	b.vectorSource = second
	matching := second.gen
	second.gen.Fingerprint = "other-model"
	second.gen.Model = "other"
	pushRecallFixture(t, b, false)
	for _, mode := range []string{"vector", "hybrid"} {
		page, err := query(mode)
		require.NoError(t, err)
		assert.Equal(t, []string{"south"}, page.ExcludedWorkstations)
	}
	second.gen = matching
	second.pending = true
	pushRecallFixture(t, b, false)
	checkStale("south (lag unknown")
	second.pending = false
	pushRecallFixture(t, b, false)
	checkBoth()
	b.vectorSource = nil
	editRecallFixture(t, b.local, "UPDATE recall_entries SET title='Repack crates'")
	pushRecallFixture(t, b, false)
	checkBoth()
	installRecallSearcher(t, store, src.gen, 0, encode)
	checkStale("south (lag 1 revision)")
	installRecallSearcher(t, store, src.gen, 1, encode)
	editRecallFixture(t, b.local, "UPDATE recall_entries SET title='Seal crates'")
	pushRecallFixture(t, b, false)
	checkStale("south (lag 2 revisions)")
	// A switch retires the old coverage; skipped pushes above still advance lag.
	second.gen.Fingerprint = "different-model"
	second.gen.Model = "second"
	revision, err := b.local.RecallCorpusRevision(ctx)
	second.gen.CorpusRevision = revision
	require.NoError(t, err)
	b.vectorSource = second
	pushRecallFixture(t, b, false)
	editRecallFixture(t, b.local, "UPDATE recall_entries SET title='Mark crates'")
	pushRecallFixture(t, b, false)
	for _, mode := range []string{"vector", "hybrid"} {
		page, err := query(mode)
		require.NoError(t, err)
		assert.Equal(t, []string{"south"}, page.ExcludedWorkstations)
		require.Len(t, page.RecallEntries, 1)
	}
	editRecallFixture(t, a.local, "UPDATE recall_entries SET title='Box apples'")
	editRecallFixture(t, a.local, "UPDATE recall_entries SET title='Pack apples'")
	pushRecallFixture(t, a, false)
	checkStale("north (lag 2 revisions)")
	page, err := store.QueryRecallEntries(ctx, db.RecallQuery{Text: "crates"})
	require.NoError(t, err)
	assert.Len(t, page.RecallEntries, 2)
}

func TestPGRecallVectorOwnershipAndEviction(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	url := testPGSchemaURL(t, pgPushTestSchema)
	a, store, src := recallStation(t, url, "north", "apple", []float32{1, 0, 0})
	b, _, second := recallStation(t, url, "south", "pear", []float32{0, 1, 0})
	pushRecallFixture(t, a, false)
	var id int64
	require.NoError(t, a.pg.QueryRowContext(ctx, `SELECT id FROM vector_generations WHERE fingerprint=$1`, src.gen.Fingerprint).Scan(&id))
	table := vectorChunkTable(id)
	for _, entry := range []string{"apple", "missing"} {
		second.hashes[entry] = "foreign"
		second.docs[entry] = []storage.VectorPushDoc{vdoc(entry, "doc-"+entry, 0, "", "", []float32{0, 1, 0})}
	}
	pushRecallFixture(t, b, false)
	installRecallSearcher(t, store, src.gen, 0, fixedEncoder([]float32{1, 0, 0}))
	page, err := store.QueryRecallEntries(ctx, db.RecallQuery{Text: "warehouse", Mode: "vector"})
	require.NoError(t, err)
	require.Len(t, page.RecallEntries, 2)
	assert.Equal(t, "apple", page.RecallEntries[0].ID)
	assert.Equal(t, float64(1), page.RecallEntries[0].Score)
	check := func(n int) {
		t.Helper()
		for _, table := range []string{table, "recall_vector_documents", "recall_vector_push_state"} {
			assert.Equal(t, n, countRows(t, a.pg, "SELECT count(*) FROM "+table), table)
		}
	}
	check(2)
	pushRecallFixture(t, a, false)
	check(2)
	editRecallFixture(t, a.local, "DELETE FROM recall_entries")
	pushRecallFixture(t, a, false)
	check(1)
	b.local.SetArchiveContent(config.ArchiveContentUsage)
	pushRecallFixture(t, b, false)
	check(0)
}

func TestPGRecallVectorScopedCoverageAndSwitch(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	url := testPGSchemaURL(t, pgPushTestSchema)
	s, store, src := recallStation(t, url, "north", "apple", []float32{1, 0, 0})
	other, _, _ := recallStation(t, url, "south", "pear", []float32{0, 1, 0})
	seedRecall(t, s.local, "berry-source", "berry")
	editRecallFixture(t, s.local, `UPDATE sessions SET project='garden' WHERE id='berry-source'`)
	src.hashes["berry"] = "hash-berry"
	src.docs["berry"] = []storage.VectorPushDoc{vdoc("berry", "doc-berry", 0, "", "", []float32{0, 0, 1})}
	var err error
	src.gen.CorpusRevision, err = s.local.RecallCorpusRevision(ctx)
	require.NoError(t, err)
	s.vectorSource = nil
	pushRecallFixture(t, s, false)
	pushRecallFixture(t, other, false)
	s.vectorSource = src
	scope := func(project string) {
		s.projects = []string{project}
		s.syncStateTarget = pushSyncStateScope("", s.projects, nil)
		s.syncState = newScopedSyncStateStore(s.local, s.syncStateTarget, false)
	}
	scope("orchard")
	pushRecallFixture(t, s, false)
	installRecallSearcher(t, store, src.gen, 0, fixedEncoder([]float32{1, 0, 0}))
	for _, mode := range []string{"vector", "hybrid"} {
		page, err := store.QueryRecallEntries(ctx, db.RecallQuery{Text: "warehouse", Mode: mode, SourceSessionID: "berry-source"})
		require.NoError(t, err)
		assert.Equal(t, []string{"north"}, page.ExcludedWorkstations)
	}
	_, err = s.pg.ExecContext(ctx, `DELETE FROM vector_generation_machines WHERE machine IN (SELECT publication FROM recall_vector_push_state WHERE entry_id='apple')`)
	require.NoError(t, err)
	_, err = store.QueryRecallEntries(ctx, db.RecallQuery{Text: "warehouse", Mode: "vector"})
	require.ErrorIs(t, err, db.ErrSemanticUnavailable)
	assert.ErrorContains(t, err, "publication scope unknown")
	pushRecallFixture(t, s, false)
	scope("garden")
	pushRecallFixture(t, s, false)
	var old int64
	require.NoError(t, s.pg.QueryRowContext(ctx, `SELECT id FROM vector_generations WHERE fingerprint=$1`, src.gen.Fingerprint).Scan(&old))
	scope("orchard")
	src.gen.Fingerprint = "new-model"
	src.gen.Model = "new"
	pushRecallFixture(t, s, false)
	assert.Equal(t, 0, countRows(t, s.pg, `SELECT count(*) FROM `+vectorChunkTable(old)+` WHERE doc_key='doc-apple'`))
	assert.Equal(t, 1, countRows(t, s.pg, `SELECT count(*) FROM `+vectorChunkTable(old)+` WHERE doc_key='doc-berry'`))
	assert.Equal(t, 2, countRows(t, s.pg, `SELECT count(*) FROM recall_vector_push_state WHERE generation_id=`+fmt.Sprint(old)))
	page, err := store.QueryRecallEntries(ctx, db.RecallQuery{Text: "warehouse", Mode: "vector"})
	require.NoError(t, err)
	assert.Equal(t, []string{"north"}, page.ExcludedWorkstations)
	// An unfiltered switch supersedes every remaining scope of this owner.
	s.projects, s.syncState, s.syncStateTarget = nil, nil, ""
	pushRecallFixture(t, s, false)
	assert.Equal(t, 1, countRows(t, s.pg, `SELECT count(*) FROM `+vectorChunkTable(old)))
	assert.Equal(t, 1, countRows(t, s.pg, `SELECT count(*) FROM recall_vector_push_state WHERE generation_id=`+fmt.Sprint(old)))
}

func TestPGRecallVectorDropAndSnapshot(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, store, src := recallStation(t, testPGSchemaURL(t, pgPushTestSchema), "east", "apple", []float32{1, 0, 0})
	pushRecallFixture(t, s, false)
	installRecallSearcher(t, store, src.gen, 0, func(ctx context.Context, text string) ([]float32, error) {
		_, err := s.local.ReviewRecallEntry(ctx, "apple", db.RecallReviewApprove)
		require.NoError(t, err)
		s.vectorSource = nil
		pushRecallFixture(t, s, false)
		return []float32{1, 0, 0}, nil
	})
	_, err := store.QueryRecallEntries(ctx, db.RecallQuery{Mode: "vector", Text: "warehouse"})
	require.ErrorContains(t, err, "retry")
	src.gen.Fingerprint = "fruit-v2"
	src.gen.Params[vector.CorpusFingerprintParam] = "other"
	s.vectorSource = src
	pushRecallFixture(t, s, false)
	_, err = store.QueryRecallEntries(ctx, db.RecallQuery{Mode: "vector", Text: "warehouse"})
	require.ErrorContains(t, err, "ambiguous Recall generations")
	for _, part := range []string{"fruit", "fruit-v1", "fruit-v2", "orchard", "other"} {
		assert.ErrorContains(t, err, part)
	}
	_, err = store.QueryRecallEntries(ctx, db.RecallQuery{Text: "inventory"})
	require.NoError(t, err)
	gens, err := ListVectorGenerations(ctx, s.pg)
	require.NoError(t, err)
	require.Len(t, gens, 2)
	assert.Empty(t, gens[0].Machines)
	require.Len(t, gens[1].Machines, 1)
	assert.Contains(t, gens[1].Machines[0], "east (corpus=counter-v1:")
	assert.Contains(t, gens[1].Machines[0], "index=counter-v1:")
	require.NoError(t, DropVectorGeneration(ctx, s.pg, gens[0].ID))
	assert.Equal(t, 1, countRows(t, s.pg, "SELECT count(*) FROM recall_vector_push_state"))
	assert.Equal(t, 1, countRows(t, s.pg, "SELECT count(*) FROM recall_vector_documents"))
	installRecallSearcher(t, store, src.gen, 0, fixedEncoder([]float32{1, 0, 0}))
	page, err := store.QueryRecallEntries(ctx, db.RecallQuery{Mode: "hybrid", Text: "warehouse", TrustedOnly: true})
	require.NoError(t, err)
	require.Len(t, page.RecallEntries, 1)
	assert.Equal(t, "apple", page.RecallEntries[0].ID)
	require.NoError(t, DropVectorGeneration(ctx, s.pg, gens[1].ID))
	assert.Zero(t, countRows(t, s.pg, "SELECT count(*) FROM recall_vector_documents"))
}

func TestPGRecallEmptyPendingPublication(t *testing.T) {
	t.Parallel()
	s, _ := recallFixture(t, testPGSchemaURL(t, pgPushTestSchema))
	s.vectorSource = &recallPushFixture{pending: true, fakeVectorSource: fakeVectorSource{
		gen: storage.VectorGenerationInfo{Fingerprint: "fruit", Model: "fruit", Dimension: 3,
			Params: map[string]string{"doc_unit_scheme": "recall_entry_v2", vector.CorpusFingerprintParam: "orchard"}},
	}}
	_, err := s.pushRecallWithVectors(t.Context(), false, false, nil)
	require.NoError(t, err)
	assert.Zero(t, countRows(t, s.pg, "SELECT count(*) FROM vector_generations WHERE fingerprint='fruit'"))
	pushRecallFixture(t, s, false)
}

func TestPGRecallScopedWitnessFreshness(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, store, src := recallStation(t, testPGSchemaURL(t, pgPushTestSchema), "north", "apple", []float32{1, 0, 0})
	s.projects = []string{"orchard"}
	s.syncStateTarget = pushSyncStateScope("", s.projects, nil)
	s.syncState = newScopedSyncStateStore(s.local, s.syncStateTarget, false)
	pushRecallFixture(t, s, false)
	installRecallSearcher(t, store, src.gen, 0, fixedEncoder([]float32{1, 0, 0}))
	s.projects, s.syncState, s.syncStateTarget = nil, nil, ""
	s.vectorSource = nil
	editRecallFixture(t, s.local, "UPDATE recall_entries SET title='Pack apples'")
	pushRecallFixture(t, s, false)
	for _, mode := range []string{"vector", "hybrid"} {
		_, err := store.QueryRecallEntries(ctx, db.RecallQuery{Text: "inventory", Mode: mode})
		require.ErrorIs(t, err, db.ErrSemanticUnavailable)
		assert.ErrorContains(t, err, "north (lag 1 revision)")
	}
	src.gen.CorpusRevision, _ = s.local.RecallCorpusRevision(ctx)
	s.vectorSource = src
	pushRecallFixture(t, s, true)
	assert.Equal(t, 1, countRows(t, s.pg, "SELECT count(*) FROM vector_generation_machines"))
	seedRecall(t, s.local, "new-source", "new-entry")
	s.vectorSource = nil
	pushRecallFixture(t, s, false)
	installRecallSearcher(t, store, src.gen, 10, fixedEncoder([]float32{1, 0, 0}))
	for _, mode := range []string{"vector", "hybrid"} {
		page, err := store.QueryRecallEntries(ctx, db.RecallQuery{Text: "inventory", Mode: mode})
		require.NoError(t, err)
		assert.Empty(t, page.ExcludedWorkstations)
	}
}
