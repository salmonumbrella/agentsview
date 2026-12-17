package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

type recallRunKey struct{}

// A pass shares its committed run ID across transactions. Outside a pass the
// transaction owner keeps a local run and opens it on the first change.
type recallRun struct {
	id               int64
	kind, generation string
}

func recallRunFor(ctx context.Context, kind, generation string) recallRun {
	if id, ok := ctx.Value(recallRunKey{}).(int64); ok {
		return recallRun{id: id}
	}
	return recallRun{kind: kind, generation: generation}
}

func (r *recallRun) open(ctx context.Context, tx *sql.Tx, status string) error {
	switch r.kind {
	case "extract", "activate", "review", "import", "reconcile", "sync":
	default:
		return fmt.Errorf("invalid recall run kind %q", r.kind)
	}
	return tx.QueryRowContext(ctx, `
		INSERT INTO recall_runs(kind, generation, status, finished_at)
		VALUES (?, ?, ?, CASE WHEN ? = 'completed'
		  THEN strftime('%Y-%m-%dT%H:%M:%fZ','now') ELSE '' END)
		RETURNING id`, r.kind, r.generation, status, status).Scan(&r.id)
}

// StartRecallRun brackets a multi-transaction extraction or import. The
// returned function closes the run even if its caller was cancelled.
func (db *DB) StartRecallRun(
	ctx context.Context, kind, generation string,
) (context.Context, func(error) error, error) {
	r := recallRun{kind: kind, generation: generation}
	if err := db.Update(ctx, func(tx *sql.Tx) error { return r.open(ctx, tx, "running") }); err != nil {
		return ctx, nil, fmt.Errorf("starting recall run: %w", err)
	}
	finish := func(passErr error) error {
		status := "completed"
		if ctx.Err() != nil || errors.Is(passErr, context.Canceled) || errors.Is(passErr, context.DeadlineExceeded) {
			status = "interrupted"
		} else if passErr != nil {
			status = "failed"
		}
		// Persist the outcome after cancellation without delaying shutdown indefinitely.
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		return db.Update(cleanup, func(tx *sql.Tx) error {
			if status == "completed" {
				if _, err := tx.ExecContext(cleanup, `
					DELETE FROM recall_runs WHERE id = ? AND NOT EXISTS
					  (SELECT 1 FROM recall_changes WHERE run_id = ?)`, r.id, r.id); err != nil {
					return err
				}
			}
			_, err := tx.ExecContext(cleanup, `
				UPDATE recall_runs SET status = ?,
				  finished_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')
				WHERE id = ?`, status, r.id)
			return err
		})
	}
	return context.WithValue(ctx, recallRunKey{}, r.id), finish, nil
}

// InterruptRecallRuns is called only when taking exclusive archive ownership.
// Maintenance workers temporarily borrow that ownership from a live daemon.
func (db *DB) InterruptRecallRuns(ctx context.Context) error {
	return db.Update(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			UPDATE recall_runs SET status = 'interrupted',
			  finished_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')
			WHERE status = 'running'`)
		return err
	})
}

// capture selects the exact rows the caller mutates.
func (r *recallRun) capture(
	ctx context.Context, tx *sql.Tx, kind, reason, replacedBy, selection string, args ...any,
) error {
	return r.captureSelected(ctx, tx, kind, reason, replacedBy, selection, true, args...)
}

func (r *recallRun) captureSelected(
	ctx context.Context, tx *sql.Tx, kind, reason, replacedBy, selection string, snapshot bool, args ...any,
) error {
	text := "'', ''"
	switch {
	case kind == "created" && reason == "",
		kind == "promoted" && reason == "generation-swap",
		kind == "restored" && reason == "evidence-unsupported",
		kind == "updated" && reason == "context-changed",
		kind == "reviewed" && (reason == "" || reason == "owner-rejected"),
		kind == "revoked" && reason == "evidence-unsupported",
		kind == "removed" && reason == "privacy-retraction":
	case kind == "superseded" && reason == "knowledge-update" && replacedBy != "",
		kind == "removed" && (reason == "transcript-changed" || reason == "generation-swap" || reason == "ineligible"):
		// A concurrent move to trash may have scrubbed history before this reset.
		const visible = `EXISTS (SELECT 1 FROM sessions
			WHERE id = recall_entries.source_session_id AND deleted_at IS NULL AND secret_leak_count = 0
			AND NOT EXISTS (SELECT 1 FROM secret_findings WHERE session_id = sessions.id))`
		if snapshot {
			text = "CASE WHEN " + visible + " THEN title ELSE '' END, CASE WHEN " + visible + " THEN body ELSE '' END"
		}
	default:
		return fmt.Errorf("invalid Recall change %q with reason %q", kind, reason)
	}
	if r.id == 0 {
		var anyMatch bool
		if err := tx.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM "+selection+")", args...).Scan(&anyMatch); err != nil {
			return err
		}
		if !anyMatch {
			return nil
		}
		if err := r.open(ctx, tx, "completed"); err != nil {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, `
		INSERT INTO recall_changes
		  (run_id, seq, kind, reason, replaced_by, entry_id, session_id, previous_title, previous_body)
		SELECT ?, (SELECT coalesce(max(seq), 0) FROM recall_changes WHERE run_id = ?) + row_number() OVER (),
		  ?, ?, ?, id, source_session_id, `+text+" FROM "+selection,
		append([]any{r.id, r.id, kind, reason, replacedBy}, args...)...)
	if err != nil {
		return fmt.Errorf("recording Recall %s: %w", kind, err)
	}
	return nil
}

func scrubRecallChangesTx(ctx context.Context, tx *sql.Tx, sessionIDs string, args ...any) error {
	_, err := tx.ExecContext(ctx, `
		UPDATE recall_changes SET previous_title = '', previous_body = ''
		WHERE session_id IN (`+sessionIDs+`) AND (previous_title != '' OR previous_body != '')`, args...)
	return err
}

func copyRecallHistoryTx(ctx context.Context, tx *sql.Tx) error {
	exists, err := attachedRecallTableExistsTx(ctx, tx, "recall_runs")
	if err != nil || !exists {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO recall_runs(id, kind, generation, started_at, finished_at, status)
		SELECT id, kind, generation, started_at, finished_at, status FROM old_db.recall_runs`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT OR IGNORE INTO recall_changes
		  (id, run_id, seq, changed_at, kind, entry_id, replaced_by, reason,
		   previous_title, previous_body, session_id)
		SELECT c.id, c.run_id, c.seq, c.changed_at, c.kind, c.entry_id, c.replaced_by, c.reason,
		  CASE WHEN s.deleted_at IS NULL AND s.secret_leak_count = 0 AND NOT EXISTS
		    (SELECT 1 FROM secret_findings sf WHERE sf.session_id = s.id)
		    THEN c.previous_title ELSE '' END,
		  CASE WHEN s.deleted_at IS NULL AND s.secret_leak_count = 0 AND NOT EXISTS
		    (SELECT 1 FROM secret_findings sf WHERE sf.session_id = s.id)
		    THEN c.previous_body ELSE '' END, s.id
		FROM old_db.recall_changes c
		LEFT JOIN _codex_page_metadata m ON m.source_id = c.session_id
		JOIN main.sessions s ON s.id = coalesce(m.target_id, c.session_id)`); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
		DELETE FROM recall_runs WHERE status = 'completed' AND NOT EXISTS
		  (SELECT 1 FROM recall_changes WHERE run_id = recall_runs.id)`)
	return err
}

// PruneRecallHistory bounds rows inspected as well as rows deleted under
// the writer lock. Extraction reuses positional IDs on digest resets, so
// only the latest creation of a surviving entry describes its origin.
func (db *DB) PruneRecallHistory(ctx context.Context, cutoff time.Time) error {
	before := cutoff.UTC().Format(extractTimeLayout)
	for _, step := range []struct{ table, predicate string }{
		{"recall_changes", `EXISTS (
		 SELECT 1 FROM recall_runs r WHERE r.id = recall_changes.run_id
		 AND r.status != 'running' AND r.finished_at < ?
		) AND (kind != 'created' OR NOT EXISTS (
		 SELECT 1 FROM recall_entries e WHERE e.id = recall_changes.entry_id
		  AND e.source_session_id = recall_changes.session_id
		) OR EXISTS (
		 SELECT 1 FROM recall_changes newer WHERE newer.kind = 'created'
		  AND newer.entry_id = recall_changes.entry_id AND newer.id > recall_changes.id
		))`},
		{"recall_runs", `status != 'running' AND finished_at < ? AND NOT EXISTS
			(SELECT 1 FROM recall_changes WHERE run_id = recall_runs.id)`},
	} {
		var after int64
		for {
			var end int64
			err := db.Update(ctx, func(tx *sql.Tx) error {
				err := tx.QueryRowContext(ctx, `
					SELECT coalesce(max(id),0) FROM (
					 SELECT id FROM `+step.table+` WHERE id > ? ORDER BY id LIMIT 500
					)`, after).Scan(&end)
				if err != nil || end == 0 {
					return err
				}
				_, err = tx.ExecContext(ctx, "DELETE FROM "+step.table+
					" WHERE id > ? AND id <= ? AND "+step.predicate, after, end, before)
				return err
			})
			if err != nil {
				return err
			}
			if end == 0 {
				break
			}
			after = end
		}
	}
	return nil
}
