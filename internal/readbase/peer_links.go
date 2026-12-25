// ABOUTME: Reads the rows a replica's peer message links are matched from, with
// ABOUTME: the SQL PostgreSQL and ClickHouse share.
package readbase

import (
	"context"
	"fmt"
	"time"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/peerlink"
)

// PeerRows reads a replica's peerlink rows, choosing the same ones as the
// SQLite queries in internal/peerlink.
type PeerRows struct {
	Querier CommitLinkQuerier
	Dialect db.QueryDialect
	// Within returns a predicate holding column to the sessions that can have
	// a message in a time span. A backend that seeks messages by time leaves
	// it nil.
	Within func(b *db.QueryBuilder, column string, span peerlink.Span) string
}

// PeerSends reads the Bash calls of span that can hold an hc send.
func (p PeerRows) PeerSends(ctx context.Context, span peerlink.Span) ([]peerlink.Row, error) {
	b := db.NewQueryBuilder(p.Dialect, 0)
	messages := p.messages(b, span, "", "role = 'assistant' AND model != '<synthetic>'")
	calls := "(SELECT session_id, message_ordinal, call_index, input_json FROM tool_calls WHERE " +
		p.held(b, span, "session_id", "message_ordinal") + " AND category = 'Bash' AND " +
		p.Dialect.Position("input_json", "'hc'") + " > 0 AND " +
		p.Dialect.Position("input_json", "'send'") + " > 0) tc"
	return p.read(ctx, b, span, "tc.call_index, tc.input_json", messages+`
		JOIN `+calls+` ON tc.session_id = m.session_id AND tc.message_ordinal = m.ordinal`)
}

// PeerReceipts reads the received messages of span.
func (p PeerRows) PeerReceipts(ctx context.Context, span peerlink.Span) ([]peerlink.Row, error) {
	b := db.NewQueryBuilder(p.Dialect, 0)
	messages := p.messages(b, span, ", content", "source_subtype = 'peer_message'")
	return p.read(ctx, b, span, "0, m.content", messages)
}

// held is true of one table's rows that can belong to span. An empty ordinal
// column holds sessions only.
func (p PeerRows) held(b *db.QueryBuilder, span peerlink.Span, session, ordinal string) string {
	switch {
	case span.SessionID == "" && p.Within == nil:
		return "TRUE"
	case span.SessionID == "":
		return p.Within(b, session, span)
	case ordinal == "":
		return session + " = " + b.Add(span.SessionID)
	default:
		return session + " = " + b.Add(span.SessionID) + " AND " + ordinal + " = " + b.Add(span.Ordinal)
	}
}

// messages is the FROM item holding span's messages that pass filter.
func (p PeerRows) messages(b *db.QueryBuilder, span peerlink.Span, columns, filter string) string {
	where := p.held(b, span, "session_id", "ordinal") + " AND timestamp IS NOT NULL"
	if span.SessionID == "" {
		where += " AND timestamp >= " + b.CursorTimestamp(span.From.Format(time.RFC3339))
		where += " AND timestamp < " + b.CursorTimestamp(span.To.Format(time.RFC3339))
	}
	return "(SELECT session_id, ordinal, timestamp" + columns + " FROM messages WHERE " + where +
		" AND source_type != 'inherited' AND " + filter + ") m"
}

func (p PeerRows) read(
	ctx context.Context, b *db.QueryBuilder, span peerlink.Span, body, from string,
) ([]peerlink.Row, error) {
	sessions := "(SELECT id, agent, source_archive_id FROM sessions WHERE " +
		p.held(b, span, "id", "") + " AND deleted_at IS NULL) s"
	rows, err := p.Querier.QueryContext(ctx,
		"SELECT m.session_id, s.agent, m.ordinal, m.timestamp, s.source_archive_id, "+body+
			" FROM "+from+" JOIN "+sessions+" ON s.id = m.session_id", b.Args()...)
	if err != nil {
		return nil, fmt.Errorf("querying peer messages: %w", err)
	}
	defer rows.Close()
	var found []peerlink.Row
	for rows.Next() {
		var r peerlink.Row
		if err := rows.Scan(&r.SessionID, &r.Agent, &r.Ordinal, &r.At, &r.Archive, &r.CallIndex, &r.Body); err != nil {
			return nil, fmt.Errorf("scanning peer message: %w", err)
		}
		found = append(found, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading peer messages: %w", err)
	}
	return found, nil
}
