package db

import (
	"context"
	"database/sql"
	"fmt"

	"go.kenn.io/agentsview/internal/parser"
)

// FirstMessageIsPromptSQL holds when the first_message of sessions, aliased s,
// is the user's own text. It is the SQL form of Session.PromptPreview.
const FirstMessageIsPromptSQL = "(s.user_message_count > 0 OR s.peer_message_count = 0)"

// PromptPreview returns first_message when it is the user's own text. A session
// with no typed prompt is titled with a peer message, which must not be
// classified or graded as something the user wrote.
func (s Session) PromptPreview() *string {
	if s.UserMessageCount == 0 && s.PeerMessageCount > 0 {
		return nil
	}
	return s.FirstMessage
}

// ApplyPeerMessages counts a transcript's peer messages and titles a session
// that has no typed prompt and no title with the first one that has text.
// messages must be the whole transcript, after UserMessageCount is set.
func ApplyPeerMessages(session *Session, messages []Message) {
	count := 0
	for _, message := range messages {
		if message.SourceSubtype != parser.SourceSubtypePeerMessage {
			continue
		}
		count++
		if session.UserMessageCount == 0 &&
			(session.FirstMessage == nil || *session.FirstMessage == "") {
			if title := parser.PeerMessagePreview(message.Content); title != "" {
				session.FirstMessage = &title
			}
		}
	}
	session.PeerMessageCount = count
}

// backfillPeerMessagesTx fills peer_message_count from stored messages, and the
// title of sessions with no prompt and no title, when the column is added.
// Changed rows get local_modified_at so mirrors push them again.
func backfillPeerMessagesTx(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, `
		UPDATE sessions SET
			peer_message_count = peers.n,
			local_modified_at = strftime('%Y-%m-%dT%H:%M:%fZ','now')
		FROM (
			SELECT session_id, COUNT(*) AS n FROM messages
			WHERE source_subtype = ? GROUP BY session_id
		) AS peers
		WHERE sessions.id = peers.session_id`,
		parser.SourceSubtypePeerMessage,
	); err != nil {
		return fmt.Errorf("counting stored peer messages: %w", err)
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT m.session_id, m.content
		FROM sessions s
		JOIN messages m ON m.session_id = s.id AND m.source_subtype = ?
		WHERE s.peer_message_count > 0 AND s.user_message_count = 0
		  AND COALESCE(s.first_message, '') = ''
		ORDER BY m.session_id, m.ordinal`,
		parser.SourceSubtypePeerMessage,
	)
	if err != nil {
		return fmt.Errorf("reading stored peer messages: %w", err)
	}
	defer rows.Close()
	titles := make(map[string]string)
	for rows.Next() {
		var id, content string
		if err := rows.Scan(&id, &content); err != nil {
			return fmt.Errorf("scanning stored peer message: %w", err)
		}
		if titles[id] == "" {
			titles[id] = parser.PeerMessagePreview(content)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("reading stored peer messages: %w", err)
	}
	for id, title := range titles {
		if title == "" {
			continue
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE sessions SET first_message = ? WHERE id = ?`, title, id,
		); err != nil {
			return fmt.Errorf("titling session %s: %w", id, err)
		}
	}
	return nil
}
