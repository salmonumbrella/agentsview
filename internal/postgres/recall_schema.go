package postgres

import (
	"context"
	"database/sql"
)

func bumpRecallRevisionTx(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, "UPDATE recall_revision SET revision = revision + 1 WHERE singleton")
	return err
}

// Preserve the archive's fixed-width UTC text for list bounds and cursors.
// Evidence IDs are local to a workstation, so only the pair is unique.
const recallDDL = `
CREATE TABLE IF NOT EXISTS recall_revision (
    singleton BOOLEAN PRIMARY KEY CHECK (singleton),
    revision BIGINT NOT NULL
);
INSERT INTO recall_revision VALUES (true, 0) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS recall_entries (
    id TEXT PRIMARY KEY,
    type TEXT NOT NULL, scope TEXT NOT NULL, status TEXT NOT NULL, review_state TEXT NOT NULL,
    title TEXT NOT NULL, body TEXT NOT NULL, trigger TEXT NOT NULL,
    confidence DOUBLE PRECISION, uncertainty TEXT NOT NULL,
    project TEXT NOT NULL, cwd TEXT NOT NULL, git_branch TEXT NOT NULL, agent TEXT NOT NULL,
    source_session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
    source_episode_id TEXT NOT NULL, source_run_id TEXT NOT NULL,
    extractor_method TEXT NOT NULL, model TEXT NOT NULL,
    transferable BOOLEAN NOT NULL, provenance_ok BOOLEAN NOT NULL,
    supersedes_entry_id TEXT NOT NULL, superseded_by_entry_id TEXT NOT NULL,
    created_at TEXT NOT NULL, updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_recall_entries_source_session ON recall_entries(source_session_id);
CREATE INDEX IF NOT EXISTS idx_recall_entries_updated ON recall_entries(updated_at DESC, id);
CREATE TABLE IF NOT EXISTS recall_evidence (
    entry_id TEXT NOT NULL REFERENCES recall_entries(id) ON DELETE CASCADE,
    id BIGINT NOT NULL, session_id TEXT NOT NULL,
    message_start_ordinal BIGINT NOT NULL, message_end_ordinal BIGINT NOT NULL,
    message_start_source_uuid TEXT NOT NULL, message_end_source_uuid TEXT NOT NULL,
    content_digest TEXT NOT NULL, tool_use_id TEXT NOT NULL, snippet TEXT NOT NULL,
    PRIMARY KEY(entry_id, id)
);
CREATE TABLE IF NOT EXISTS recall_push_state (
    session_id TEXT PRIMARY KEY REFERENCES sessions(id) ON DELETE CASCADE,
    agg_hash TEXT NOT NULL
);
`
