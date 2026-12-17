package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"slices"

	"go.kenn.io/agentsview/internal/storage"
	"go.kenn.io/kit/vector/pgvector"
)

// One document per entry. Cascades evict all generations in the same
// transaction as removal, even on usage-only pushes or a skipped vector pass.
const recallVectorDDL = `
CREATE TABLE IF NOT EXISTS recall_vector_documents (
    doc_key TEXT PRIMARY KEY,
    entry_id TEXT UNIQUE NOT NULL REFERENCES recall_entries(id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS recall_vector_push_state (
    generation_id BIGINT NOT NULL REFERENCES vector_generations(id) ON DELETE CASCADE,
    entry_id TEXT NOT NULL REFERENCES recall_vector_documents(entry_id) ON DELETE CASCADE,
    doc_agg_hash TEXT NOT NULL,
    publication TEXT NOT NULL,
    PRIMARY KEY (generation_id, entry_id)
);
CREATE INDEX IF NOT EXISTS idx_recall_vector_state_entry ON recall_vector_push_state(entry_id);
`

func (s *Sync) prepareRecallVectors(ctx context.Context, info storage.VectorGenerationInfo, res *storage.VectorPushResult) error {
	if skip, err := s.prepareVectorBaseSchema(ctx, res); skip || err != nil {
		return err
	}
	if _, err := s.pg.ExecContext(ctx, recallVectorDDL); err != nil {
		return err
	}
	const machines = "vector_generation_machines"
	existing, err := loadExistingColumns(ctx, s.pg, nil, machines)
	if err != nil {
		return err
	}
	if _, err := ensureColumns(ctx, s.pg, existing, []columnMigration{
		{table: machines, column: "corpus_revision", def: "corpus_revision TEXT"},
		{table: machines, column: "index_revision", def: "index_revision TEXT"},
	}); err != nil {
		return err
	}
	res.GenerationID, err = s.registerVectorGeneration(ctx, info)
	if err != nil {
		return err
	}
	// Message vectors can use an unpublished recipe. Recall depends on
	// the scheme to distinguish its chunk tables during eviction.
	var published bool
	if err := s.pg.QueryRowContext(ctx, "SELECT "+recallGenerationSQL+" FROM vector_generations g WHERE id=$1", res.GenerationID).Scan(&published); err != nil {
		return err
	}
	if !published {
		return errors.New("could not publish Recall vector generation recipe")
	}
	return nil
}

func (s *Sync) pushRecallWithVectors(ctx context.Context, full, fullVectors bool, failed map[string]struct{}) (storage.VectorPushResult, error) {
	var res storage.VectorPushResult
	var exp storage.VectorExport
	var info storage.VectorGenerationInfo
	source, ok := s.vectorSource.(storage.RecallVectorPushSource)
	if ok && !s.local.ArchiveContent().UsageOnly() {
		var err error
		exp, info, err = source.BeginRecallExport(ctx, s.local)
		if err != nil {
			return res, err
		}
		if exp != nil {
			defer exp.Close()
		}
		if info.IsRecall() {
			revision, err := s.local.RecallCorpusRevision(ctx)
			if err != nil {
				return res, err
			}
			// A source that has never published entries has no coverage to block.
			if revision == "counter-v1:0" {
				info = storage.VectorGenerationInfo{}
			}
		}
		if info.IsRecall() {
			if err := s.prepareRecallVectors(ctx, info, &res); err != nil {
				return res, err
			}
		}
	}
	if res.GenerationID == 0 {
		res.Skipped = true
		var exists bool
		if err := s.pg.QueryRowContext(ctx, "SELECT to_regclass('recall_vector_documents') IS NOT NULL").Scan(&exists); err != nil {
			return res, err
		}
		if !exists {
			return res, s.pushRecall(ctx, full, failed)
		}
	}
	// Publish the corpus watermark before changing entries. Even a
	// --no-vectors push advances every previously published generation.
	key, err := s.vectorGenerationWitnessKey(ctx)
	if err != nil {
		return res, err
	}
	rev, err := s.local.RecallCorpusRevision(ctx)
	if err != nil {
		return res, err
	}
	if err := s.advanceRecallCorpus(ctx, key, rev, res.GenerationID, exp == nil || info.CorpusRevision == ""); err != nil {
		return res, err
	}
	if err := s.pushRecall(ctx, full, failed); err != nil {
		return res, err
	}
	// The local writer can commit while the session snapshot is walking.
	// An older revision here could make a stale export look current.
	current, err := s.local.RecallCorpusRevision(ctx)
	if err != nil {
		return res, err
	}
	if current != rev {
		rev = current
		if err := s.advanceRecallCorpus(ctx, key, rev, 0, false); err != nil {
			return res, err
		}
	}
	if exp == nil || res.GenerationID == 0 || info.CorpusRevision == "" {
		res.Skipped = true
		return res, nil
	}
	err = s.pushRecallVectors(ctx, exp, key, rev, full || fullVectors, failed, &res)
	return res, err
}

func (s *Sync) advanceRecallCorpus(ctx context.Context, key, revision string, genID int64, pending bool) error {
	owner, err := s.vectorOwnerIdentity(ctx)
	if err != nil {
		return err
	}
	tx, err := s.pg.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	retired := int64(0)
	if genID != 0 {
		// Retire only this publication's old generation. An unfiltered push
		// supersedes all publications of the same archive.
		rows, err := tx.QueryContext(ctx, `SELECT DISTINCT m.generation_id FROM vector_generation_machines m
			JOIN vector_generations g ON g.id=m.generation_id
			WHERE g.params->>'doc_unit_scheme'='recall_entry_v2' AND m.generation_id<>$1
			AND (m.machine=$2 OR ($3 AND $4<>'' AND split_part(split_part(m.machine, '|push_marker:', 2), ':scope:', 1)=$4))`, genID, key, !s.isFiltered(), owner.markerID)
		if err != nil {
			return err
		}
		var old []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				_ = rows.Close()
				return err
			}
			old = append(old, id)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		for _, id := range old {
			predicate := `p.generation_id=$1 AND s.owner_marker=$2 AND s.owner_marker<>'' AND (p.publication=$3 OR $4)`
			args := []any{id, owner.markerID, key, !s.isFiltered()}
			if _, err := tx.ExecContext(ctx, `DELETE FROM `+vectorChunkTable(id)+` WHERE doc_key IN
				(SELECT d.doc_key FROM recall_vector_push_state p JOIN recall_vector_documents d ON d.entry_id=p.entry_id
				 JOIN recall_entries r ON r.id=p.entry_id JOIN sessions s ON s.id=r.source_session_id WHERE `+predicate+`)`, args...); err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM recall_vector_push_state p USING recall_entries r, sessions s
				WHERE r.id=p.entry_id AND s.id=r.source_session_id AND `+predicate, args...); err != nil {
				return err
			}
		}
		result, err := tx.ExecContext(ctx, `DELETE FROM vector_generation_machines m USING vector_generations g
			WHERE g.id=m.generation_id AND g.params->>'doc_unit_scheme'='recall_entry_v2' AND m.generation_id<>$1
			AND (m.machine=$2 OR ($3 AND $4<>'' AND split_part(split_part(m.machine, '|push_marker:', 2), ':scope:', 1)=$4))`, genID, key, !s.isFiltered(), owner.markerID)
		if err != nil {
			return err
		}
		retired, err = result.RowsAffected()
		if err != nil {
			return err
		}
	}
	result, err := tx.ExecContext(ctx, `UPDATE vector_generation_machines m SET corpus_revision=$2
		FROM vector_generations g WHERE g.id=m.generation_id
		AND (m.machine=$1 OR ($3<>'' AND split_part(split_part(m.machine, '|push_marker:', 2), ':scope:', 1)=$3))
		AND g.params->>'doc_unit_scheme'='recall_entry_v2' AND corpus_revision IS DISTINCT FROM $2`, key, revision, owner.markerID)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if genID != 0 {
		// A new or rebuilding workstation blocks the whole generation
		// until a complete export commits. Keep a prior good index during a top-up.
		result, err = tx.ExecContext(ctx, `INSERT INTO vector_generation_machines
			(generation_id,machine,corpus_revision) VALUES ($1,$2,$3)
			ON CONFLICT (generation_id,machine) DO UPDATE SET index_revision=NULL
			WHERE $4 AND vector_generation_machines.index_revision IS NOT NULL`, genID, key, revision, pending)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		changed += n
	}
	if changed+retired > 0 {
		if err := bumpRecallRevisionTx(ctx, tx); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Commit the generation delta and its completed revision together. A failed
// export cannot leave an apparently current, partially replaced ranking.
func (s *Sync) pushRecallVectors(ctx context.Context, exp storage.VectorExport, key, revision string, full bool, failed map[string]struct{}, res *storage.VectorPushResult) error {
	hashes, err := exp.SessionDocHashes(ctx, nil)
	if err != nil {
		return err
	}
	owner, err := s.vectorOwnerIdentity(ctx)
	if err != nil {
		return err
	}
	tx, err := s.pg.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	// Read the generation's delta in one round trip. Order locks by the
	// source session, as the entry writer does when it rebinds an ID.
	rows, err := tx.QueryContext(ctx, `SELECT r.id, s.owner_marker, s.machine, s.id, r.status, p.doc_agg_hash, p.publication
		FROM recall_entries r JOIN sessions s ON s.id=r.source_session_id
		LEFT JOIN recall_vector_push_state p ON p.entry_id=r.id AND p.generation_id=$2
		WHERE r.id=ANY($1) ORDER BY s.id,r.id FOR UPDATE OF s,r`,
		slices.Collect(maps.Keys(hashes)), res.GenerationID)
	if err != nil {
		return err
	}
	defer rows.Close()
	var changed, sessions []string
	res.SessionsDeferred = len(hashes)
	for rows.Next() {
		var marker, machine, previous, publication sql.NullString
		var id, session, status string
		if err := rows.Scan(&id, &marker, &machine, &session, &status, &previous, &publication); err != nil {
			return err
		}
		if _, skip := failed[session]; skip || status != "accepted" {
			continue
		}
		res.SessionsDeferred--
		switch {
		case !owner.owns(marker.String, machine.String):
			res.Conflicts++
		case !full && previous.Valid && previous.String == hashes[id] && publication.String == key:
			res.SessionsUnchanged++
		default:
			changed = append(changed, id)
			sessions = append(sessions, session)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	var excluded map[string]struct{}
	if s.isFiltered() {
		excluded, err = s.localOutOfScopeVectorSessions(ctx, sessions)
		if err != nil {
			return err
		}
	}
	chunks, err := pgvector.AttachChunks[string](ctx, tx, vectorChunkTable(res.GenerationID))
	if err != nil {
		return err
	}
	for i, id := range changed {
		if _, skip := excluded[sessions[i]]; skip {
			continue
		}
		docs, hash, err := exp.SessionDocs(ctx, id)
		if err != nil {
			return err
		}
		if hash != hashes[id] || len(docs) != 1 || docs[0].SessionID != id || len(docs[0].Chunks) == 0 {
			return fmt.Errorf("incomplete Recall vector export for entry %q", id)
		}
		doc := docs[0]
		var storedKey string
		if err := tx.QueryRowContext(ctx, `INSERT INTO recall_vector_documents(doc_key,entry_id)
			VALUES ($1,$2) ON CONFLICT (entry_id) DO UPDATE SET entry_id=excluded.entry_id
			RETURNING doc_key`, doc.DocKey, id).Scan(&storedKey); err != nil {
			return err
		}
		if storedKey != doc.DocKey {
			return fmt.Errorf("conflicting Recall document key for entry %q", id)
		}
		n, err := writeVectorChunks(ctx, tx, chunks, []string{doc.DocKey}, docs, nil)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO recall_vector_push_state(generation_id,entry_id,doc_agg_hash,publication)
			VALUES ($1,$2,$3,$4) ON CONFLICT (generation_id,entry_id) DO UPDATE SET doc_agg_hash=excluded.doc_agg_hash, publication=excluded.publication`, res.GenerationID, id, hash, key); err != nil {
			return err
		}
		res.ChunksPushed += n
		res.DocsPushed++
	}
	completed := exp.Generation().CorpusRevision
	if len(failed) != 0 {
		// No coverage claim while session publication is incomplete.
		completed = ""
	}
	result, err := tx.ExecContext(ctx, `UPDATE vector_generation_machines SET index_revision=NULLIF($3,''), last_push_at=now()
		WHERE generation_id=$1 AND machine=$2 AND corpus_revision=$4`, res.GenerationID, key, completed, revision)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return errors.New("Recall generation changed during push, retry")
	}
	// A completed unfiltered export replaces this owner's scoped witnesses.
	if !s.isFiltered() && completed != "" && completed == revision && owner.markerID != "" {
		if _, err := tx.ExecContext(ctx, `DELETE FROM vector_generation_machines m WHERE m.generation_id=$1 AND m.machine<>$2
			AND split_part(split_part(m.machine, '|push_marker:', 2), ':scope:', 1)=$3`, res.GenerationID, key, owner.markerID); err != nil {
			return err
		}
	}
	if err := bumpRecallRevisionTx(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}
