package db

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"fmt"
	"strings"
	"time"

	"go.kenn.io/agentsview/internal/dream"
	"go.kenn.io/agentsview/internal/stringutil"
	"go.kenn.io/agentsview/internal/timeutil"
)

// DreamMachine accepts a single archive identity, including proven former
// identities and the local alias. Display labels never determine ownership.
func (db *DB) DreamMachine(ctx context.Context, machine string) (string, error) {
	if machine == "" || strings.TrimSpace(machine) != machine || strings.Contains(machine, ",") {
		return "", fmt.Errorf("%w: expected one machine identity", dream.ErrInvalidInput)
	}
	return ResolveMachineAliases(ctx, db, machine)
}

// SaveDreamDigest freezes the first completed result for a machine and day.
// A concurrent caller re-reads the winner after this operation.
func (db *DB) SaveDreamDigest(ctx context.Context, d dream.Digest) error {
	if err := db.requireWritable(); err != nil {
		return err
	}
	if err := db.requireDerivedTextStorage("dream digests"); err != nil {
		return err
	}
	machine, err := db.DreamMachine(ctx, d.Machine)
	if err != nil {
		return err
	}
	if !timeutil.IsValidDate(d.Date) {
		return fmt.Errorf("%w: invalid dream date", dream.ErrInvalidInput)
	}
	d.Machine = machine
	snapshot, err := json.Marshal(d, json.Deterministic(true))
	if err != nil {
		return fmt.Errorf("encoding dream digest: %w", err)
	}
	return db.Update(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `INSERT INTO dream_digests
   (machine,date,timezone,built_at,snapshot_json) VALUES (?,?,?,?,?)
   ON CONFLICT(machine,date) DO NOTHING`, machine, d.Date, d.Timezone, d.BuiltAt.UTC().Format(time.RFC3339Nano), string(snapshot))
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			return err
		}
		return recordDreamSources(ctx, tx, d)
	})
}

// Record dependencies under the writer lock. A permanent deletion or
// retraction can happen while the provider is scoring a candidate.
func recordDreamSources(ctx context.Context, tx *sql.Tx, d dream.Digest) error {
	for _, finding := range d.Findings {
		c := finding.Candidate
		if c.SessionID != "" {
			var valid bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sessions
      WHERE id=? AND machine=? AND deleted_at IS NULL AND NOT EXISTS
       (SELECT 1 FROM excluded_sessions WHERE id=sessions.id))`, c.SessionID, d.Machine).Scan(&valid); err != nil {
				return err
			}
			if !valid {
				return fmt.Errorf("dream source session changed during scoring")
			}
			if id, ok := strings.CutPrefix(c.ID, "recall:"); ok {
				var text string
				if err := tx.QueryRowContext(ctx, `SELECT substr(title || char(10) || body,1,?) FROM recall_entries
       WHERE id=? AND source_session_id=? AND status='accepted' AND provenance_ok=1`, dreamTextRunes+1, id, c.SessionID).Scan(&text); err != nil {
					return fmt.Errorf("checking dream recall source: %w", err)
				}
				if stringutil.TruncateRunes(text, dreamTextRunes-1, "…") != c.Text {
					return fmt.Errorf("dream recall source changed during scoring")
				}
			}
			if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO dream_digest_sources
      (machine,date,session_id,candidate_id) VALUES (?,?,?,?)`, d.Machine, d.Date, c.SessionID, c.ID); err != nil {
				return err
			}
		}
		if finding.ComparedID != "" {
			var session string
			if err := tx.QueryRowContext(ctx, `SELECT session_id FROM dream_digest_sources
      WHERE candidate_id=? AND machine=? AND date<? ORDER BY date DESC LIMIT 1`, finding.ComparedID, d.Machine, d.Date).Scan(&session); err != nil {
				return fmt.Errorf("checking prior dream source: %w", err)
			}
			if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO dream_digest_sources
      (machine,date,session_id,candidate_id) VALUES (?,?,?,?)`, d.Machine, d.Date, session, finding.ComparedID); err != nil {
				return err
			}
		}
	}
	return nil
}

// DreamDigest returns a frozen day, or the latest day for an empty date.
func (db *DB) DreamDigest(ctx context.Context, machine, date string) (dream.Digest, error) {
	return db.readDream(ctx, machine, date, false)
}

// PreviousDreamDigest excludes the requested day even during manual backfill.
func (db *DB) PreviousDreamDigest(ctx context.Context, machine, beforeDate string) (dream.Digest, error) {
	return db.readDream(ctx, machine, beforeDate, true)
}

func (db *DB) readDream(ctx context.Context, machine, date string, previous bool) (dream.Digest, error) {
	var d dream.Digest
	machine, err := db.DreamMachine(ctx, machine)
	if err != nil {
		return d, err
	}
	query := `SELECT snapshot_json FROM dream_digests WHERE machine=?`
	args := []any{machine}
	if previous {
		query += " AND date < ?"
		args = append(args, date)
	} else if date != "" {
		query += " AND date = ?"
		args = append(args, date)
	}
	var snapshot []byte
	if err := db.getReader().QueryRowContext(ctx, query+" ORDER BY date DESC LIMIT 1", args...).Scan(&snapshot); err != nil {
		return d, err
	}
	if err := json.Unmarshal(snapshot, &d); err != nil {
		return dream.Digest{}, fmt.Errorf("decoding dream digest: %w", err)
	}
	return d, nil
}
