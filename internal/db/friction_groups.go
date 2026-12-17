package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"go.kenn.io/agentsview/internal/friction"
)

var ErrFrictionGroupsUnavailable = errors.New("friction groups are unavailable on this schema; upgrade the writable archive or push to upgrade the PostgreSQL replica")

var FrictionGroupKinds = []string{string(friction.KindError), string(friction.KindCorrection)}

type FrictionErrorGroupReader interface {
	FrictionErrorGroups(ctx context.Context, kind, sessionID string, limit int) ([]FrictionErrorGroup, error)
}

// FrictionErrorGroup is a group of current errors or corrections with the
// location of its most recent finding.
type FrictionErrorGroup struct {
	GroupKey        string     `json:"group_key,omitempty"`
	ToolName        string     `json:"tool_name" doc:"Tool name for errors or normalized reply for corrections"`
	Title           string     `json:"title"`
	OccurrenceCount int        `json:"occurrence_count"`
	SessionCount    int        `json:"session_count"`
	SessionID       string     `json:"session_id"`
	MessageOrdinal  int        `json:"message_ordinal"`
	CallIndex       *int       `json:"call_index,omitempty"`
	OccurredAt      *time.Time `json:"occurred_at,omitempty"`
}

// FrictionErrorGroups reads the archive without starting a backfill. Old
// read-only archives continue to serve existing findings and patterns.
func (db *DB) FrictionErrorGroups(ctx context.Context, kind, sessionID string, limit int) ([]FrictionErrorGroup, error) {
	if !slices.Contains(FrictionGroupKinds, kind) {
		return nil, fmt.Errorf("invalid friction group kind %q", kind)
	}
	release, err := db.acquireBulkRead(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	reader := db.getReader()
	var hasKey bool
	if err = reader.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM pragma_table_info('friction_findings') WHERE name = ?
	)`, kind+"_group_key").Scan(&hasKey); err != nil {
		return nil, fmt.Errorf("checking friction group support: %w", err)
	}
	if !hasKey {
		return nil, ErrFrictionGroupsUnavailable
	}
	return ReadFrictionErrorGroups(ctx, reader.QueryContext, false, kind, sessionID, limit)
}

// ReadFrictionErrorGroups runs the same ranking on SQLite and PostgreSQL.
// Each coordinate counts once. Keyless errors stand alone, while corrections
// reviewed before grouping was available wait for their next review.
func ReadFrictionErrorGroups(
	ctx context.Context, query func(context.Context, string, ...any) (*sql.Rows, error),
	pg bool, kind, sessionID string, limit int,
) ([]FrictionErrorGroup, error) {
	if !slices.Contains(FrictionGroupKinds, kind) {
		return nil, fmt.Errorf("invalid friction group kind %q", kind)
	}
	corrections := kind == string(friction.KindCorrection)
	prefix := friction.ErrorGroupKeyPrefix
	if corrections {
		prefix = friction.CorrectionGroupKeyPrefix
	}
	rows, err := query(ctx, frictionErrorGroupsSQL(pg, sessionID != "", corrections),
		friction.RulesVersion, sessionID, prefix, kind, NormalizeFrictionLimit(limit))
	if err != nil {
		return nil, fmt.Errorf("querying friction groups: %w", err)
	}
	defer rows.Close()
	groups := []FrictionErrorGroup{}
	for rows.Next() {
		var g FrictionErrorGroup
		var key sql.NullString
		var occurred any
		if err := rows.Scan(&key, &g.ToolName, &g.Title, &g.SessionID, &g.MessageOrdinal,
			&g.CallIndex, &occurred, &g.OccurrenceCount, &g.SessionCount); err != nil {
			return nil, fmt.Errorf("scanning friction group: %w", err)
		}
		g.GroupKey = key.String
		if corrections {
			g.ToolName = friction.NormalizeCorrection(g.ToolName)
		}
		switch ts := occurred.(type) {
		case time.Time:
			g.OccurredAt = new(ts.UTC())
		case int64:
			g.OccurredAt = new(time.UnixMicro(ts).UTC())
		}
		groups = append(groups, g)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading friction groups: %w", err)
	}
	return groups, nil
}

func frictionErrorGroupsSQL(pg, oneSession, corrections bool) string {
	// PostgreSQL stores microseconds; compare SQLite's RFC3339Nano text at
	// the same precision so both stores rank alike.
	timeSort := "agentsview_timestamp_unix_micro(coalesce(ff.occurred_at, ''))"
	collation := "BINARY"
	valid := `ff.call_index >= 0 AND EXISTS (SELECT 1 FROM messages m JOIN tool_calls tc ON tc.message_id = m.id
		WHERE m.session_id = ff.session_id AND m.ordinal = ff.message_ordinal AND tc.call_index = ff.call_index)`
	scope := ""
	if pg {
		timeSort = "ff.occurred_at"
		collation = `"C"`
		valid = `ff.call_index >= 0 AND EXISTS (SELECT 1 FROM tool_calls tc JOIN messages m
			ON m.session_id = tc.session_id AND m.ordinal = tc.message_ordinal
			WHERE tc.session_id = ff.session_id AND tc.message_ordinal = ff.message_ordinal AND tc.call_index = ff.call_index)`
		scope = " AND s.provenance_kind <> 'raw'"
	}
	label := "ff.tool_name"
	key := "CASE WHEN substr(ff.error_group_key, 1, length(key_prefix)) = key_prefix THEN ff.error_group_key END"
	if corrections {
		label = "ff.text"
		key = "ff.correction_group_key"
		valid = `ff.call_index IS NULL AND substr(ff.correction_group_key, 1, length(key_prefix)) = key_prefix
			AND EXISTS (SELECT 1 FROM messages m WHERE m.session_id = ff.session_id AND m.ordinal = ff.message_ordinal)`
	}
	if oneSession {
		scope += " AND s.id = (SELECT session_filter FROM settings)"
	}
	return strings.NewReplacer(
		"@time@", timeSort, "@collate@", collation, "@valid@", valid, "@scope@", scope,
		"@label@", label, "@key@", key,
	).Replace(`
WITH settings AS (
	SELECT CAST($1 AS TEXT) AS current_version, CAST($2 AS TEXT) AS session_filter, CAST($3 AS TEXT) AS key_prefix
), findings AS (
	SELECT ff.session_id, ff.message_ordinal, ff.call_index, @label@ AS tool_name, ff.title, @time@ AS sort_at,
		@key@ AS group_key,
		row_number() OVER (PARTITION BY ff.session_id COLLATE @collate@, ff.message_ordinal, ff.call_index
			ORDER BY ff.seq, ff.id) AS coordinate_rank
	FROM friction_findings ff JOIN sessions s ON s.id = ff.session_id CROSS JOIN settings
	WHERE s.deleted_at IS NULL @scope@ AND ff.kind = $4 AND ff.rules_version = current_version
		AND s.friction_rules_version = current_version AND ff.message_ordinal >= 0 AND @valid@
), bucketed AS (
	SELECT *, coalesce(group_key, 'call:' || session_id || ':' || message_ordinal || ':' || call_index)
		COLLATE @collate@ AS bucket
	FROM findings WHERE coordinate_rank = 1
), counts AS (
	SELECT bucket, count(*) AS occurrence_count, count(DISTINCT session_id COLLATE @collate@) AS session_count
	FROM bucketed GROUP BY bucket
), latest AS (
	SELECT *, row_number() OVER (PARTITION BY bucket
		ORDER BY sort_at DESC NULLS LAST, session_id COLLATE @collate@, message_ordinal, call_index) AS latest_rank
	FROM bucketed
)
SELECT l.group_key, l.tool_name, l.title, l.session_id, l.message_ordinal, l.call_index, l.sort_at,
	c.occurrence_count, c.session_count
FROM latest l JOIN counts c ON c.bucket = l.bucket
WHERE l.latest_rank = 1
ORDER BY c.occurrence_count DESC, l.sort_at DESC NULLS LAST, l.bucket COLLATE @collate@
LIMIT $5`)
}
