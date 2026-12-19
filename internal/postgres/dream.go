package postgres

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"fmt"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dream"
)

// DreamDigest serves only published snapshots. The same machine can occur
// in multiple source archives; an ambiguous day has no safe default.
func (s *Store) DreamDigest(ctx context.Context, machine, date string) (dream.Digest, error) {
	var d dream.Digest
	if s.hostedRelations {
		return d, sql.ErrNoRows
	}
	machine, err := db.ResolveMachineAliases(ctx, s, machine)
	if err != nil {
		return d, err
	}
	rows, err := s.pg.QueryContext(ctx, `SELECT snapshot_json FROM dream_digests
  WHERE machine=$1 AND date=COALESCE(NULLIF($2,''),
    (SELECT max(date) FROM dream_digests WHERE machine=$1)) LIMIT 2`, machine, date)
	if err != nil {
		return d, err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return d, err
		}
		return d, sql.ErrNoRows
	}
	var snapshot []byte
	if err := rows.Scan(&snapshot); err != nil {
		return d, err
	}
	if rows.Next() {
		return d, fmt.Errorf("ambiguous dream digest for %q across source archives", machine)
	}
	if err := rows.Err(); err != nil {
		return d, err
	}
	if err := json.Unmarshal(snapshot, &d); err != nil {
		return dream.Digest{}, fmt.Errorf("decoding dream digest: %w", err)
	}
	d.Machine = machine
	return d, nil
}

type dreamKey struct{ machine, date string }

func dreamKeys(ctx context.Context, reader pgSessionQueryer, query string, args ...any) (map[dreamKey]string, error) {
	rows, err := reader.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	keys := make(map[dreamKey]string)
	for rows.Next() {
		var key dreamKey
		var revision string
		if err := rows.Scan(&key.machine, &key.date, &revision); err != nil {
			return nil, err
		}
		keys[key] = revision
	}
	return keys, rows.Err()
}

// syncDreamDigests compares only keys on an idle push. A manual run can
// fill a gap before the newest published date, so a date cursor is unsafe.
func (s *Sync) syncDreamDigests(ctx context.Context) error {
	if s.isFiltered() || s.local.ArchiveContent().UsageOnly() {
		// Comparisons can reference another project even if every finding on
		// the day is in scope. Retract only this archive's prior publication.
		_, err := s.pg.ExecContext(ctx, "DELETE FROM dream_digests WHERE source_archive_id=$1", s.archiveID)
		return err
	}
	local, err := dreamKeys(ctx, s.local.Reader(), "SELECT machine,date,revision FROM dream_digests")
	if err != nil {
		return err
	}
	// Compare revisions as well as dates: a purged decision can be rebuilt
	// with the same clock and key. Retractions and replacements publish
	// together, including the previous key of an adopted machine.
	tx, err := s.pg.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	published, err := dreamKeys(ctx, tx, "SELECT machine,date,revision FROM dream_digests WHERE source_archive_id=$1", s.archiveID)
	if err != nil {
		return err
	}
	for key, revision := range local {
		machine := db.MirroredSessionMachine(db.Session{Machine: key.machine}, s.machine)
		target := dreamKey{machine, key.date}
		// A legacy local sentinel and a genuinely distinct named machine
		// can map to one mirror key. Do not let map order pick the winner.
		if target != key {
			if _, collision := local[target]; collision {
				return fmt.Errorf("ambiguous mirrored dream identity %q on %s", machine, key.date)
			}
		}
		seen := published[target]
		delete(published, target)
		if seen == revision {
			continue
		}
		var timezone, builtAt, snapshot string
		if err := s.local.Reader().QueryRowContext(ctx, `SELECT timezone,built_at,snapshot_json FROM dream_digests
            WHERE machine=? AND date=? AND revision=?`, key.machine, key.date, revision).Scan(&timezone, &builtAt, &snapshot); err != nil {
			return err
		}
		when, ok := ParseSQLiteTimestamp(builtAt)
		if !ok {
			return fmt.Errorf("invalid build time for dream digest %q", key.date)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO dream_digests
            (source_archive_id,machine,date,timezone,built_at,snapshot_json,revision) VALUES ($1,$2,$3,$4,$5,$6,$7)
            ON CONFLICT(source_archive_id,machine,date) DO UPDATE SET
                timezone=excluded.timezone,built_at=excluded.built_at,
                snapshot_json=excluded.snapshot_json,revision=excluded.revision`,
			s.archiveID, machine, key.date, timezone, when, snapshot, revision); err != nil {
			return err
		}
	}
	for removed := range published {
		if _, err := tx.ExecContext(ctx, `DELETE FROM dream_digests
            WHERE source_archive_id=$1 AND machine=$2 AND date=$3`, s.archiveID, removed.machine, removed.date); err != nil {
			return err
		}
	}
	return tx.Commit()
}
