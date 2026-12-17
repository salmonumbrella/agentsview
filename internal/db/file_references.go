package db

import (
	"context"
	"database/sql"
)

// FileReferencePosition identifies a retained image in a message, tool result,
// or result event. Message images have no tool coordinates.
type FileReferencePosition struct {
	MessageOrdinal int     `json:"message_ordinal"`
	CallIndex      *int    `json:"call_index"`
	ToolUseID      *string `json:"tool_use_id"`
	ToolName       *string `json:"tool_name"`
	EventIndex     *int    `json:"event_index"`
	ImageIndex     int     `json:"image_index"`
	SHA256         string  `json:"sha256"`
}

type FileDigestOccurrence struct {
	SessionID string `json:"session_id"`
	FileReferencePosition
}

type FileDigestResult struct {
	Occurrences []FileDigestOccurrence `json:"occurrences"`
	Total       int                    `json:"total"`
}

// FileReferencesByDigest counts and pages the same live archive snapshot.
// Events identify their owning call by session, message and stored call index.
// Tool use IDs can be absent or repeated.
func (db *DB) FileReferencesByDigest(ctx context.Context, digest string, offset, limit int) (FileDigestResult, error) {
	const matches = `
        WITH ranked_calls AS (SELECT tc.*, MAX(COALESCE(tc.call_index,0), ROW_NUMBER() OVER (PARTITION BY tc.message_id ORDER BY tc.call_index,tc.id)-1) AS resolved_index FROM tool_calls tc WHERE tc.message_id IN (SELECT t.message_id FROM image_text_occurrences o JOIN tool_calls t ON t.id=o.call_id WHERE o.image_hash=?1 UNION SELECT m.id FROM image_text_occurrences o JOIN tool_result_events e ON e.id=o.event_id JOIN messages m ON m.session_id=e.session_id AND m.ordinal=e.tool_call_message_ordinal WHERE o.image_hash=?1))
		SELECT o.session_id, m.ordinal, tc.resolved_index AS call_index,
		       COALESCE(tc.tool_use_id, '') AS tool_use_id, tc.tool_name,
		       NULL AS event_index, o.image_index, o.rowid AS occurrence_id
		FROM image_text_occurrences o
		JOIN sessions s ON s.id=o.session_id AND s.deleted_at IS NULL
		JOIN ranked_calls tc ON tc.id=o.call_id AND tc.session_id=o.session_id
		JOIN messages m ON m.id=tc.message_id AND m.session_id=o.session_id
		WHERE o.image_hash=?1
		UNION ALL
		SELECT o.session_id, m.ordinal, e.call_index, COALESCE(tc.tool_use_id, ''),
		       tc.tool_name, e.event_index, o.image_index, o.rowid
		FROM image_text_occurrences o
		JOIN sessions s ON s.id=o.session_id AND s.deleted_at IS NULL
		JOIN tool_result_events e ON e.id=o.event_id AND e.session_id=o.session_id
		JOIN messages m ON m.session_id=e.session_id AND m.ordinal=e.tool_call_message_ordinal
		JOIN ranked_calls tc ON tc.message_id=m.id AND tc.session_id=e.session_id
			AND tc.resolved_index=e.call_index
		WHERE o.image_hash=?1`
	result := FileDigestResult{Occurrences: []FileDigestOccurrence{}}
	if err := db.requireImageTextStorage(); err != nil {
		return result, err
	}
	tx, err := db.getReader().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return result, err
	}
	defer func() { _ = tx.Rollback() }()
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM ("+matches+")", digest).Scan(&result.Total); err != nil {
		return result, err
	}
	if offset >= result.Total {
		return result, nil
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT session_id, ordinal, call_index, tool_use_id, tool_name, event_index, image_index
		FROM (`+matches+`)
		ORDER BY session_id, ordinal, call_index, event_index, image_index, occurrence_id
		LIMIT ?2 OFFSET ?3`, digest, limit, offset)
	if err != nil {
		return result, err
	}
	defer rows.Close()
	for rows.Next() {
		var o FileDigestOccurrence
		if err := rows.Scan(&o.SessionID, &o.MessageOrdinal, &o.CallIndex, &o.ToolUseID, &o.ToolName, &o.EventIndex, &o.ImageIndex); err != nil {
			return result, err
		}
		o.SHA256 = digest
		result.Occurrences = append(result.Occurrences, o)
	}
	return result, rows.Err()
}
