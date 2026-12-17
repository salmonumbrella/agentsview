package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/storage"
	kitvec "go.kenn.io/kit/vector"
)

func (s *Store) SetRecallVectorSearcher(v db.RecallVectorSearcher) {
	state := s.runtimeState()
	state.vectorMu.Lock()
	defer state.vectorMu.Unlock()
	state.recallSearcher = v
}

func (s *Store) SetRecallSemanticUnavailableReason(reason string) {
	state := s.runtimeState()
	state.vectorMu.Lock()
	defer state.vectorMu.Unlock()
	state.recallUnavailableReason = reason
}

func (s *Store) queryRecallSemantic(ctx context.Context, r recallReader, q db.RecallQuery) (db.RecallPage, error) {
	state := s.runtimeState()
	state.vectorMu.RLock()
	searcher, reason := state.recallSearcher, state.recallUnavailableReason
	state.vectorMu.RUnlock()
	if searcher == nil {
		if reason == "" {
			reason = "no matching Recall embedding generation on this hub"
		}
		return db.RecallPage{}, db.NewSemanticUnavailableError(reason)
	}
	v, ok := searcher.(*recallVectorSearcher)
	if !ok {
		return db.QueryRecallEntriesSemantic(ctx, r, searcher, q)
	}
	// Read witnesses, candidates, and both ranking legs on one snapshot.
	// Release it before checking for concurrent commits, even on a one-connection pool.
	bound := *v
	bound.vectorSearcher = v.inTx(r.Tx)
	page, err := db.QueryRecallEntriesSemantic(ctx, r, &bound, q)
	if err != nil {
		return db.RecallPage{}, err
	}
	page.ExcludedWorkstations, err = bound.excludedWorkstations(ctx, q)
	if err != nil {
		return db.RecallPage{}, err
	}
	if err := r.Rollback(); err != nil {
		return db.RecallPage{}, err
	}
	if err := v.ValidateRecallSnapshot(ctx, bound.snapshot); err != nil {
		return db.RecallPage{}, err
	}
	return page, nil
}

func (Backend) OpenRecallVectorSearcher(ctx context.Context, store storage.ReplicaStore, gen storage.VectorGenerationInfo, maxLag int, encode storage.VectorQueryEncoder) (db.RecallVectorSearcher, string, error) {
	v, reason, err := openPGVectorSearcher(ctx, store, gen, 0, encode)
	if v == nil {
		return nil, reason, err
	}
	return &recallVectorSearcher{vectorSearcher: v, fingerprint: gen.Fingerprint, maxLag: maxLag}, "", nil
}

type recallVectorSearcher struct {
	*vectorSearcher
	fingerprint string
	maxLag      int
	snapshot    db.RecallVectorSnapshot // only on the query-local transaction copy
	queryVector []float32               // only on the query-local transaction copy
}

// The chunk table can grow after startup. Stop when KNN exhausts it.
func (*recallVectorSearcher) MaxRecallSearchCandidates() int { return 0 }

func (v *recallVectorSearcher) currentSnapshot(ctx context.Context) (db.RecallVectorSnapshot, error) {
	var snap db.RecallVectorSnapshot
	err := v.queryExecutor().QueryRowContext(ctx, `SELECT g.fingerprint, revision::text
  FROM vector_generations g CROSS JOIN recall_revision WHERE g.id=$1`, v.genID).Scan(&snap.GenerationFingerprint, &snap.CorpusRevision)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && snap.GenerationFingerprint != v.fingerprint) {
		return snap, db.NewSemanticUnavailableError("Recall generation changed, restart pg serve")
	}
	if err != nil {
		return snap, err
	}
	rows, err := v.queryExecutor().QueryContext(ctx, `SELECT other.fingerprint, other.model, other.params->>'corpus_fingerprint'
  FROM vector_generations g JOIN vector_generations other ON other.model=g.model AND other.dimension=g.dimension
   AND other.params - 'corpus_fingerprint' = g.params - 'corpus_fingerprint'
  WHERE g.id=$1 ORDER BY other.id`, v.genID)
	if err != nil {
		return snap, err
	}
	defer rows.Close()
	var gens []storage.VectorGenerationInfo
	for rows.Next() {
		var g storage.VectorGenerationInfo
		var corpus sql.NullString
		if err := rows.Scan(&g.Fingerprint, &g.Model, &corpus); err != nil {
			return snap, err
		}
		g.Params = map[string]string{"corpus_fingerprint": corpus.String}
		gens = append(gens, g)
	}
	if err := rows.Err(); err != nil {
		return snap, err
	}
	if len(gens) > 1 {
		return snap, db.NewSemanticUnavailableError(storage.RecallGenerationAmbiguity(gens))
	}
	return snap, nil
}

func (v *recallVectorSearcher) ValidateRecallSnapshot(ctx context.Context, snap db.RecallVectorSnapshot) error {
	if v.tx != nil {
		// The repeatable-read snapshot is pinned through hybrid fusion.
		// queryRecallSemantic checks the live revision after releasing it.
		return nil
	}
	current, err := v.currentSnapshot(ctx)
	if err != nil {
		return err
	}
	if current != snap {
		if err := v.checkFreshness(ctx); err != nil {
			return err
		}
		return db.NewSemanticUnavailableError("Recall corpus changed during search, retry the query")
	}
	return nil
}

func (v *recallVectorSearcher) checkFreshness(ctx context.Context) error {
	// Chunks without a publication witness cannot be attributed safely.
	var unknown bool
	if err := v.queryExecutor().QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM recall_vector_push_state p WHERE p.generation_id=$1 AND
		NOT EXISTS (SELECT 1 FROM vector_generation_machines m
		 WHERE m.generation_id=p.generation_id AND m.machine=p.publication))`, v.genID).Scan(&unknown); err != nil {
		return err
	}
	if unknown {
		return db.NewSemanticUnavailableError("Recall vector publication scope unknown, retry after its owner republishes")
	}
	rows, err := v.queryExecutor().QueryContext(ctx, `SELECT machine, index_revision, corpus_revision
		FROM vector_generation_machines WHERE generation_id=$1 ORDER BY machine`, v.genID)
	if err != nil {
		return err
	}
	defer rows.Close()
	var stale []string
	found := false
	for rows.Next() {
		found = true
		var machine string
		var completed, corpus sql.NullString
		if err := rows.Scan(&machine, &completed, &corpus); err != nil {
			return err
		}
		if completed.Valid && corpus.Valid && db.RecallRevisionFresh(completed.String, corpus.String, v.maxLag) {
			continue
		}
		lag := "lag unknown (index incomplete)"
		if n, ok := db.RecallCorpusRevisionLag(completed.String, corpus.String); ok {
			lag = fmt.Sprintf("lag %d revisions", n)
			if n == 1 {
				lag = "lag 1 revision"
			}
		} else if completed.Valid && corpus.Valid {
			lag = "lag unknown (revision mismatch)"
		}
		stale = append(stale, vectorGenerationMachineDisplayName(machine)+" ("+lag+")")
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !found {
		return db.NewSemanticUnavailableError("Recall generation has no completed push")
	}
	if len(stale) > 0 {
		return db.NewSemanticUnavailableError(fmt.Sprintf("stale Recall index (max lag %d): %s", v.maxLag, strings.Join(stale, ", ")))
	}
	return nil
}

func (v *recallVectorSearcher) SearchRecall(ctx context.Context, query string, limit int) ([]db.RecallVectorHit, bool, db.RecallVectorSnapshot, error) {
	snap, err := v.currentSnapshot(ctx)
	if err != nil {
		return nil, false, snap, err
	}
	if v.tx != nil {
		v.snapshot = snap
	}
	if err := v.checkFreshness(ctx); err != nil {
		return nil, false, snap, err
	}
	vec := v.queryVector
	if vec == nil {
		vec, err = v.encodeQuery(ctx, query)
		if err != nil {
			return nil, false, snap, err
		}
		if v.tx != nil {
			v.queryVector = vec
		}
	}
	chunks, err := v.knnChunks(ctx, vec, limit)
	if err != nil {
		return nil, false, snap, err
	}
	docs, err := kitvec.RollupByDocument(chunks)
	if err != nil {
		return nil, false, snap, err
	}
	keys := make([]string, len(docs))
	for i, d := range docs {
		keys[i] = d.Doc
	}
	rows, err := v.queryExecutor().QueryContext(ctx, `SELECT doc_key,entry_id FROM recall_vector_documents WHERE doc_key=ANY($1)`, keys)
	if err != nil {
		return nil, false, snap, err
	}
	defer rows.Close()
	entries := make(map[string]string, len(docs))
	for rows.Next() {
		var key, id string
		if err := rows.Scan(&key, &id); err != nil {
			return nil, false, snap, err
		}
		entries[key] = id
	}
	if err := rows.Err(); err != nil {
		return nil, false, snap, err
	}
	hits := make([]db.RecallVectorHit, 0, len(docs))
	for _, doc := range docs {
		id, ok := entries[doc.Doc]
		if !ok {
			return nil, false, snap, db.NewSemanticUnavailableError("incomplete Recall vector generation, retry after a full push")
		}
		hits = append(hits, db.RecallVectorHit{EntryID: id, Score: doc.Score})
	}
	return hits, len(chunks) < limit, snap, nil
}

// excludedWorkstations reports only owners with entries in the requested corpus.
func (v *recallVectorSearcher) excludedWorkstations(ctx context.Context, q db.RecallQuery) ([]string, error) {
	b := db.NewQueryBuilder(db.PostgresQueryDialect(), 0)
	where := b.RecallEntryWhere(q)
	gen := b.Add(v.genID)
	rows, err := v.queryExecutor().QueryContext(ctx, `SELECT DISTINCT COALESCE(meta.value, s.machine) FROM sessions s
 LEFT JOIN sync_metadata meta ON split_part(meta.key, ':scope:', 1) = 'push_marker:' || s.owner_marker AND s.owner_marker <> ''
 JOIN (SELECT id, source_session_id FROM recall_entries WHERE `+where+`) e ON e.source_session_id=s.id
 WHERE NOT EXISTS (SELECT 1 FROM vector_generation_machines m
 WHERE m.generation_id=`+gen+` AND s.owner_marker <> ''
 AND split_part(split_part(m.machine, '|push_marker:', 2), ':scope:', 1)=s.owner_marker
 AND (position(':scope:' in m.machine)=0 OR EXISTS (SELECT 1 FROM recall_vector_push_state p
 WHERE p.generation_id=m.generation_id AND p.publication=m.machine AND p.entry_id=e.id)))`, b.Args()...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		if name != "" {
			names = append(names, name)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	slices.Sort(names)
	return slices.Compact(names), nil
}
