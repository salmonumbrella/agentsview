package postgres

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log"
	"maps"
	"slices"

	"go.kenn.io/agentsview/internal/db"
)

// Recall changes independently of transcripts, including on a push that
// found no changed sessions. Only reconcile sessions whose owner matches.
func (s *Sync) pushRecall(ctx context.Context, full bool, failed map[string]struct{}) error {
	owner, err := s.vectorOwnerIdentity(ctx)
	if err != nil {
		return err
	}
	usageOnly := s.local.ArchiveContent().UsageOnly()
	state, err := s.recallPushState(ctx, owner, usageOnly)
	if err != nil {
		return fmt.Errorf("reading recall push state: %w", err)
	}
	var failures []error
	var processed int
	push := func(id string, entries []db.RecallEntry, hash string) error {
		if _, skip := failed[id]; skip && !usageOnly {
			return nil
		}
		if err := s.pushRecallSession(ctx, owner, id, entries, hash); err != nil {
			failures = append(failures, fmt.Errorf("pushing recall for session %q: %w", id, err))
		} else {
			processed++
		}
		return ctx.Err()
	}
	if !usageOnly {
		err = s.local.WalkRecallSessions(ctx, func(id, project string, entries []db.RecallEntry) error {
			previous := state[id]
			delete(state, id)
			if projectFailsFilter(project, s.projects, s.excludeProjects) {
				return nil
			}
			// Struct fields and both slices are ordered. JSON preserves field
			// boundaries, optional confidence and the original evidence IDs.
			data, err := json.Marshal(entries)
			if err != nil {
				return err
			}
			hash := fmt.Sprintf("%x", sha256.Sum256(data))
			if !full && previous == hash {
				return nil
			}
			return push(id, entries, hash)
		})
		if err != nil {
			return errors.Join(err, errors.Join(failures...))
		}
	}
	// No entries left locally. As with vector eviction, use the current
	// local project when present, and the hub project only for absent rows.
	ids := slices.Sorted(maps.Keys(state))
	if !usageOnly && s.isFiltered() {
		out := make(map[string]struct{})
		absent, err := s.scopeEvictionCandidatesByLocalProject(ctx, ids, out)
		if err != nil {
			return err
		}
		pgOut, err := s.outOfScopeVectorSessions(ctx, absent)
		if err != nil {
			return err
		}
		ids = slices.DeleteFunc(ids, func(id string) bool {
			_, local := out[id]
			_, remote := pgOut[id]
			return local || remote
		})
	}
	for _, id := range ids {
		if err := push(id, nil, ""); err != nil {
			return errors.Join(err, errors.Join(failures...))
		}
	}
	if processed > 0 {
		log.Printf("pgsync: checked recall changes for %d session(s)", processed)
	}
	return errors.Join(failures...)
}

func (s *Sync) recallPushState(ctx context.Context, owner vectorOwnerIdentity, usageOnly bool) (map[string]string, error) {
	query := "SELECT session_id, agg_hash FROM recall_push_state"
	if usageOnly {
		// Also purge entries left without a checkpoint.
		query += " UNION SELECT source_session_id, '' FROM recall_entries"
	}
	rows, err := s.pg.QueryContext(ctx, `SELECT r.session_id, r.agg_hash, s.owner_marker, s.machine
		FROM (`+query+`) r JOIN sessions s ON s.id = r.session_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	state := make(map[string]string)
	for rows.Next() {
		var id, hash string
		var marker, machine sql.NullString
		if err := rows.Scan(&id, &hash, &marker, &machine); err != nil {
			return nil, err
		}
		if owner.owns(marker.String, machine.String) {
			state[id] = hash
		}
	}
	return state, rows.Err()
}

func (s *Sync) pushRecallSession(ctx context.Context, owner vectorOwnerIdentity, session string, entries []db.RecallEntry, hash string) error {
	tx, err := s.pg.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	ids := make([]string, len(entries))
	for i, entry := range entries {
		ids[i] = entry.ID
	}
	// Lock the destination and any previous sources in one stable order.
	// Also guard ON CONFLICT below: a concurrent first insert can introduce
	// a clash after this statement took its snapshot.
	rows, err := tx.QueryContext(ctx, `SELECT id, owner_marker, machine FROM sessions
		WHERE id = $1 OR id IN (SELECT source_session_id FROM recall_entries WHERE id = ANY($2))
		ORDER BY id FOR UPDATE`, session, ids)
	if err != nil {
		return err
	}
	defer rows.Close()
	var owned []string
	for rows.Next() {
		var id string
		var marker, machine sql.NullString
		if err := rows.Scan(&id, &marker, &machine); err != nil {
			return err
		}
		if owner.owns(marker.String, machine.String) {
			owned = append(owned, id)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !slices.Contains(owned, session) {
		return nil
	}
	if len(entries) == 0 {
		if err := clearSessionRecallTx(ctx, tx, session); err != nil {
			return err
		}
		return tx.Commit()
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM recall_entries WHERE source_session_id = $1 AND id <> ALL($2)", session, ids); err != nil {
		return err
	}
	for _, entry := range entries {
		if err := upsertRecallEntry(ctx, tx, entry, owned); err != nil {
			return err
		}
	}
	if len(owned) > 1 {
		// A rebind also changes the previous source's set of entries.
		if _, err := tx.ExecContext(ctx, "UPDATE recall_push_state SET agg_hash = '' WHERE session_id = ANY($1) AND session_id <> $2", owned, session); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO recall_push_state(session_id,agg_hash) VALUES ($1,$2)
		ON CONFLICT (session_id) DO UPDATE SET agg_hash = excluded.agg_hash`, session, hash)
	if err != nil {
		return err
	}
	if err := bumpRecallRevisionTx(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

func upsertRecallEntry(ctx context.Context, tx *sql.Tx, m db.RecallEntry, owned []string) error {
	res, err := tx.ExecContext(ctx, `INSERT INTO recall_entries (
		id,type,scope,status,review_state,title,body,trigger,confidence,uncertainty,
		project,cwd,git_branch,agent,source_session_id,source_episode_id,source_run_id,
		extractor_method,model,transferable,provenance_ok,supersedes_entry_id,
		superseded_by_entry_id,created_at,updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25)
		ON CONFLICT (id) DO UPDATE SET
		type=excluded.type,scope=excluded.scope,status=excluded.status,review_state=excluded.review_state,
		title=excluded.title,body=excluded.body,trigger=excluded.trigger,confidence=excluded.confidence,
		uncertainty=excluded.uncertainty,project=excluded.project,cwd=excluded.cwd,
		git_branch=excluded.git_branch,agent=excluded.agent,source_session_id=excluded.source_session_id,
		source_episode_id=excluded.source_episode_id,source_run_id=excluded.source_run_id,
		extractor_method=excluded.extractor_method,model=excluded.model,transferable=excluded.transferable,
		provenance_ok=excluded.provenance_ok,supersedes_entry_id=excluded.supersedes_entry_id,
		superseded_by_entry_id=excluded.superseded_by_entry_id,created_at=excluded.created_at,updated_at=excluded.updated_at
		WHERE recall_entries.source_session_id = ANY($26)`,
		m.ID, sanitizePG(m.Type), sanitizePG(m.Scope), sanitizePG(m.Status), sanitizePG(m.ReviewState),
		sanitizePG(m.Title), sanitizePG(m.Body), sanitizePG(m.Trigger), m.Confidence, sanitizePG(m.Uncertainty),
		sanitizePG(m.Project), sanitizePG(m.CWD), sanitizePG(m.GitBranch), sanitizePG(m.Agent), m.SourceSessionID, m.SourceEpisodeID, m.SourceRunID,
		sanitizePG(m.ExtractorMethod), sanitizePG(m.Model), m.Transferable, m.ProvenanceOK, m.SupersedesEntryID,
		m.SupersededByEntryID, m.CreatedAt, m.UpdatedAt, owned)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("recall entry %q belongs to another owner", m.ID)
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM recall_evidence WHERE entry_id = $1", m.ID); err != nil {
		return err
	}
	for _, e := range m.Evidence {
		_, err := tx.ExecContext(ctx, `INSERT INTO recall_evidence (
			entry_id,id,session_id,message_start_ordinal,message_end_ordinal,message_start_source_uuid,
			message_end_source_uuid,content_digest,tool_use_id,snippet)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`, m.ID, e.ID, e.SessionID, e.MessageStartOrdinal,
			e.MessageEndOrdinal, e.MessageStartSourceUUID, e.MessageEndSourceUUID, e.ContentDigest, e.ToolUseID, sanitizePG(e.Snippet))
		if err != nil {
			return err
		}
	}
	return nil
}

// Usage-only projection must remove derived text in the session transaction,
// even if a later push phase fails. Older schemas may lack these tables.
func clearSessionRecallTx(ctx context.Context, tx *sql.Tx, session string) error {
	var entries, state, revision bool
	err := tx.QueryRowContext(ctx, `SELECT to_regclass('recall_entries') IS NOT NULL,
		to_regclass('recall_push_state') IS NOT NULL,
		to_regclass('recall_revision') IS NOT NULL`).Scan(&entries, &state, &revision)
	if err != nil {
		return err
	}
	if entries {
		res, err := tx.ExecContext(ctx, "DELETE FROM recall_entries WHERE source_session_id = $1", session)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil {
			return err
		} else if revision && n > 0 {
			if err := bumpRecallRevisionTx(ctx, tx); err != nil {
				return err
			}
		}
	}
	if state {
		_, err = tx.ExecContext(ctx, "DELETE FROM recall_push_state WHERE session_id = $1", session)
	}
	return err
}
