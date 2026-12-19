package clickhouse

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"

	"go.kenn.io/agentsview/internal/db"
)

var _ db.SessionSourceBinder = (*Store)(nil)

// errEvidenceUnpublished means the readable messages, tool calls or results don't all belong to the pushes the published session row describes, so its revision doesn't describe them.
var errEvidenceUnpublished = errors.New("session evidence does not match its published session row")

// SessionSourceChanged reports a read that caught a push or deletion partway through.
func (s *Store) SessionSourceChanged(err error) bool {
	return errors.Is(err, errEvidenceUnpublished)
}

// SessionSourceBinding names the push that published the visible session row
// and refuses while any evidence row comes from a push outside the ones that
// wrote the row's content, from its content_version through its rows_version,
// or while the readable messages differ in number from what those
// pushes stored. A row with no stored count reports
// db.ErrSessionRevisionUnavailable, since no retry can help it.
func (s *Store) SessionSourceBinding(ctx context.Context, id string) (string, error) {
	return s.sessionSourceBinding(ctx, id, false)
}

// InvocationSourceBinding also verifies the published tool count. A push
// can delete calls before removing the session that owned them.
func (s *Store) InvocationSourceBinding(ctx context.Context, id string) (string, error) {
	return s.sessionSourceBinding(ctx, id, true)
}

func (s *Store) sessionSourceBinding(ctx context.Context, id string, invocation bool) (string, error) {
	var results uint64
	var published, content, newest uint64
	var stored sql.NullInt64
	var toolCalls uint64
	var facts int
	// message_count can exceed the stored rows (metadata-only sessions, usage-only archives), so compare against what the push stored.
	err := s.queryRowContext(ctx,
		"SELECT push_version, content_version, rows_version, stored_message_count, fact_tool_calls, dashboard_facts_version FROM sessions PREWHERE id = ? WHERE deleted_at IS NULL", id,
	).Scan(&published, &content, &newest, &stored, &toolCalls, &facts)
	if errors.Is(err, sql.ErrNoRows) {
		// No visible row to read; the route answers not found.
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("reading clickhouse session publication: %w", err)
	}
	if !stored.Valid || (invocation && facts != dashboardFactsVersion) {
		// Rows pushed before the count existed say nothing about their evidence until a push republishes them.
		return "", fmt.Errorf("%w until the next clickhouse push republishes this session", db.ErrSessionRevisionUnavailable)
	}
	rows, err := s.queryContext(ctx, `
		SELECT 'messages', count(), min(push_version), max(push_version) FROM messages WHERE session_id = ?
		UNION ALL
		SELECT 'tool_calls', count(), min(push_version), max(push_version) FROM tool_calls WHERE session_id = ?
		UNION ALL
		SELECT 'tool_result_events', count(), min(push_version), max(push_version) FROM tool_result_events WHERE session_id = ?`,
		id, id, id)
	if err != nil {
		return "", fmt.Errorf("reading clickhouse session evidence versions: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var table string
		var count, low, high uint64
		if err := rows.Scan(&table, &count, &low, &high); err != nil {
			return "", fmt.Errorf("scanning clickhouse session evidence versions: %w", err)
		}
		// An append keeps older rows at their versions, from content_version
		// up. A push that rewrote only the session row kept rows_version, so
		// rows another push left after it stay unpublished.
		if count > 0 && (low < content || high > newest) {
			return "", fmt.Errorf("%w: %s", errEvidenceUnpublished, table)
		}
		if table == "tool_result_events" {
			results = count
		}
		// A different count means a deletion or an unpublished replacement is partway through.
		if (table == "messages" && count != uint64(stored.Int64)) || (invocation && table == "tool_calls" && count != toolCalls) {
			return "", fmt.Errorf("%w: %s missing", errEvidenceUnpublished, table)
		}
	}
	if err := rows.Err(); err != nil {
		return "", fmt.Errorf("iterating clickhouse session evidence versions: %w", err)
	}
	if invocation {
		// Results are deleted first, before the published version changes.
		return fmt.Sprintf("%d:%d", published, results), nil
	}
	return strconv.FormatUint(published, 10), nil
}
