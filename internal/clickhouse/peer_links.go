package clickhouse

import (
	"context"
	"time"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/peerlink"
	"go.kenn.io/agentsview/internal/readbase"
)

// peerSessions holds column to the sessions that can have a message in span.
// messages is ordered by (session_id, ordinal) and cannot seek a time, so the
// session times pick the sessions whose messages are read by that key.
func peerSessions(b *db.QueryBuilder, column string, span peerlink.Span) string {
	return column + " IN (SELECT id FROM sessions WHERE last_message_at >= " +
		b.CursorTimestamp(span.From.Format(time.RFC3339)) +
		" AND (started_at IS NULL OR started_at < " +
		b.CursorTimestamp(span.To.Format(time.RFC3339)) + "))"
}

func (s *Store) peerRows() readbase.PeerRows {
	return readbase.PeerRows{
		Querier: sessionsSQL{Store: s}, Dialect: db.ClickHouseQueryDialect(), Within: peerSessions,
	}
}

// PeerSends implements peerlink.Source.
func (s *Store) PeerSends(ctx context.Context, span peerlink.Span) ([]peerlink.Row, error) {
	return s.peerRows().PeerSends(ctx, span)
}

// PeerReceipts implements peerlink.Source.
func (s *Store) PeerReceipts(ctx context.Context, span peerlink.Span) ([]peerlink.Row, error) {
	return s.peerRows().PeerReceipts(ctx, span)
}
