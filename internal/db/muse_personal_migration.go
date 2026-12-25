package db

import (
	"context"
	"fmt"
)

// Source files may have expired, so name blank projects in the archive itself.
func restoreMusePersonalProjectLocked(ctx context.Context, w *writerHandle) error {
	tx, err := w.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	version, _, err := readUserVersion(ctx, tx)
	if err != nil || version >= 283 {
		return err
	}
	// One renamed session per evidence key republishes it for all of them.
	// Select them while their project is still blank.
	rows, err := tx.QueryContext(ctx, `SELECT min(s.id) FROM sessions s
		JOIN session_project_identity_snapshots p ON p.session_id = s.id
		WHERE s.agent = 'muse-personal' AND s.project = ''
		GROUP BY p.machine, p.root_path, p.git_remote`)
	if err != nil {
		return fmt.Errorf("finding blank Muse Personal projects: %w", err)
	}
	ids, err := scanStrings(rows)
	if err != nil {
		return err
	}
	const muse = `session_id IN (SELECT id FROM sessions WHERE agent = 'muse-personal')`
	for _, query := range []string{
		`UPDATE sessions SET project = 'muse_personal',
			local_modified_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')
			WHERE agent = 'muse-personal' AND project = ''`,
		`UPDATE session_project_identity_snapshots SET project = 'muse_personal' WHERE project = '' AND ` + muse,
		// Clearing a hand assignment restores original_project.
		`UPDATE session_project_assignments SET original_project = 'muse_personal' WHERE original_project = '' AND ` + muse,
	} {
		if _, err := tx.ExecContext(ctx, query); err != nil {
			return fmt.Errorf("naming Muse Personal projects: %w", err)
		}
	}
	for _, id := range ids {
		if err := reconcileSessionProjectIdentityAggregatesTx(ctx, tx, id, []string{"muse_personal"}); err != nil {
			return err
		}
	}
	return tx.Commit()
}
