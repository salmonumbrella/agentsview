package db

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"time"
)

type RecallRun struct {
	ID         int64  `json:"id"`
	Kind       string `json:"kind"`
	Generation string `json:"generation,omitempty"`
	StartedAt  string `json:"started_at"`
	FinishedAt string `json:"finished_at,omitempty"`
	Status     string `json:"status"`
	Total      int    `json:"total"`
	Created    int    `json:"created"`
	Removed    int    `json:"removed"`
	Superseded int    `json:"superseded"`
	Revoked    int    `json:"revoked"`
	Reviewed   int    `json:"reviewed"`
}

type RecallChange struct {
	ID              int64  `json:"id"`
	RunID           int64  `json:"run_id"`
	Seq             int64  `json:"seq"`
	ChangedAt       string `json:"changed_at"`
	Kind            string `json:"kind"`
	EntryID         string `json:"entry_id"`
	ReplacedBy      string `json:"replaced_by,omitempty"`
	Reason          string `json:"reason,omitempty"`
	PreviousTitle   string `json:"previous_title,omitempty"`
	PreviousBody    string `json:"previous_body,omitempty"`
	State           string `json:"state"`
	SupersededByRun int64  `json:"superseded_by_run,omitzero" required:"false"`
}

type RecallHistoryQuery struct {
	Since  string `json:"since,omitempty" jsonschema:"Inclusive RFC3339 timestamp."`
	Limit  int    `json:"limit,omitempty"`
	Cursor string `json:"cursor,omitempty"`
}

type RecallRuns struct {
	Runs       []RecallRun `json:"runs"`
	NextCursor string      `json:"next_cursor"`
}
type RecallChanges struct {
	Changes    []RecallChange `json:"changes"`
	NextCursor string         `json:"next_cursor"`
}
type RecallRunDetail struct {
	Run        RecallRun      `json:"run"`
	Changes    []RecallChange `json:"changes"`
	NextCursor string         `json:"next_cursor"`
}

type historyCursor struct {
	Version    int
	DatabaseID string
	Scope      string
	Since      string
	At         string
	ID         int64
}

func (q RecallHistoryQuery) page(scope, databaseID string) (historyCursor, int, error) {
	since, err := recallBound(q.Since)
	if err != nil {
		return historyCursor{}, 0, err
	}
	var cur historyCursor
	if q.Limit < 0 {
		return cur, 0, fmt.Errorf("%w: negative limit", ErrInvalidRecallQuery)
	}
	if q.Cursor != "" {
		b, err := base64.RawURLEncoding.DecodeString(q.Cursor)
		if err != nil || json.Unmarshal(b, &cur, json.RejectUnknownMembers(true)) != nil || cur.Version != 1 || cur.DatabaseID != databaseID || cur.Scope != scope || cur.Since != since || cur.ID <= 0 {
			return cur, 0, fmt.Errorf("%w: invalid history cursor", ErrInvalidRecallQuery)
		}
		if _, err := time.Parse(extractTimeLayout, cur.At); err != nil {
			return cur, 0, fmt.Errorf("%w: invalid history cursor", ErrInvalidRecallQuery)
		}
	}
	cur.Version, cur.DatabaseID, cur.Scope, cur.Since = 1, databaseID, scope, since
	return cur, RecallLimit(q.Limit), nil
}

func (c historyCursor) next(at string, id int64) string {
	c.At, c.ID = at, id
	data, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(data)
}

const runCounts = `
	SELECT r.id, r.kind, r.generation, r.started_at, r.finished_at, r.status,
	       count(c.id),
	       count(*) FILTER (WHERE c.kind = 'created'),
	       count(*) FILTER (WHERE c.kind = 'removed'),
	       count(*) FILTER (WHERE c.kind = 'superseded'),
	       count(*) FILTER (WHERE c.kind = 'revoked'),
	       count(*) FILTER (WHERE c.kind = 'reviewed')
	FROM `

func scanRecallRun(row rowScanner) (RecallRun, error) {
	var r RecallRun
	err := row.Scan(&r.ID, &r.Kind, &r.Generation, &r.StartedAt, &r.FinishedAt, &r.Status,
		&r.Total, &r.Created, &r.Removed, &r.Superseded, &r.Revoked, &r.Reviewed)
	return r, err
}

func (db *DB) ListRecallRuns(ctx context.Context, q RecallHistoryQuery) (*RecallRuns, error) {
	databaseID, err := db.historyDatabaseID(ctx)
	if err != nil {
		return nil, err
	}
	cur, limit, err := q.page("runs", databaseID)
	if err != nil {
		return nil, err
	}
	// Page before aggregating so a short list never counts the entire ledger.
	before := ""
	args := []any{cur.Since}
	if cur.ID > 0 {
		before = " AND (started_at,id)<(?,?)"
		args = append(args, cur.At, cur.ID)
	}
	rows, err := db.getReader().Query(ctx, runCounts+`(
			SELECT * FROM recall_runs WHERE started_at >= ?`+before+`
		 ORDER BY started_at DESC, id DESC LIMIT ?
		) r LEFT JOIN recall_changes c ON c.run_id = r.id
		GROUP BY r.id ORDER BY r.started_at DESC, r.id DESC`, append(args, limit+1)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := &RecallRuns{Runs: []RecallRun{}}
	for rows.Next() {
		if len(out.Runs) == limit {
			last := out.Runs[limit-1]
			out.NextCursor = cur.next(last.StartedAt, last.ID)
			break
		}
		r, err := scanRecallRun(rows)
		if err != nil {
			return nil, err
		}
		out.Runs = append(out.Runs, r)
	}
	return out, rows.Err()
}

func (db *DB) GetRecallRun(ctx context.Context, id int64, q RecallHistoryQuery) (*RecallRunDetail, error) {
	if id <= 0 {
		return nil, ErrInvalidRecallQuery
	}
	tx, err := db.BeginReadTx(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	run, err := scanRecallRun(tx.QueryRowContext(ctx, runCounts+`recall_runs r LEFT JOIN recall_changes c
		ON c.run_id = r.id WHERE r.id = ? GROUP BY r.id`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	databaseID, err := db.historyDatabaseID(ctx)
	if err != nil {
		return nil, err
	}
	page, err := recallChanges(ctx, tx, id, q, databaseID)
	if err != nil {
		return nil, err
	}
	return &RecallRunDetail{Run: run, Changes: page.Changes, NextCursor: page.NextCursor}, nil
}

func (db *DB) ListRecallChanges(ctx context.Context, q RecallHistoryQuery) (*RecallChanges, error) {
	databaseID, err := db.historyDatabaseID(ctx)
	if err != nil {
		return nil, err
	}
	return recallChanges(ctx, db.getReader(), 0, q, databaseID)
}

func recallChanges(ctx context.Context, reader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, runID int64, q RecallHistoryQuery, databaseID string) (*RecallChanges, error) {
	cur, limit, err := q.page(fmt.Sprintf("changes/%d", runID), databaseID)
	if err != nil {
		return nil, err
	}
	where := "c.changed_at>=?"
	order := "c.changed_at,c.id"
	args := []any{cur.Since}
	if runID != 0 {
		where += " AND c.run_id=? AND c.seq>?"
		order = "c.seq"
		args = append(args, runID, cur.ID)
	} else if cur.ID > 0 {
		where += " AND (c.changed_at,c.id)>(?,?)"
		args = append(args, cur.At, cur.ID)
	}
	rows, err := reader.QueryContext(ctx, `
		SELECT c.id, c.run_id, c.seq, c.changed_at, c.kind, c.entry_id,
		       c.replaced_by, c.reason, c.previous_title, c.previous_body,
		       CASE WHEN e.id IS NULL THEN 'unavailable'
		            WHEN e.superseded_by_entry_id != '' THEN 'superseded'
		            ELSE 'current' END,
		       coalesce((SELECT x.run_id FROM recall_changes x
		                 WHERE x.kind = 'superseded' AND x.entry_id = e.id
		                   AND x.replaced_by = e.superseded_by_entry_id
		                 ORDER BY x.id DESC LIMIT 1), 0)
		FROM recall_changes c LEFT JOIN recall_entries e
		  ON e.id = c.entry_id AND e.source_session_id = c.session_id
          AND NOT EXISTS (SELECT 1 FROM recall_changes later
            WHERE later.entry_id = c.entry_id AND later.session_id = c.session_id
              AND later.kind = 'created' AND later.id > c.id)
		WHERE `+where+" ORDER BY "+order+" LIMIT ?", append(args, limit+1)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := &RecallChanges{Changes: []RecallChange{}}
	for rows.Next() {
		if len(out.Changes) == limit {
			last := out.Changes[limit-1]
			key := last.ID
			if runID != 0 {
				key = last.Seq
			}
			out.NextCursor = cur.next(last.ChangedAt, key)
			break
		}
		var c RecallChange
		if err := rows.Scan(&c.ID, &c.RunID, &c.Seq, &c.ChangedAt, &c.Kind, &c.EntryID,
			&c.ReplacedBy, &c.Reason, &c.PreviousTitle, &c.PreviousBody,
			&c.State, &c.SupersededByRun); err != nil {
			return nil, err
		}
		out.Changes = append(out.Changes, c)
	}
	return out, rows.Err()
}

func (db *DB) historyDatabaseID(ctx context.Context) (string, error) {
	var id string
	err := db.getReader().QueryRow(ctx, "SELECT value FROM archive_metadata WHERE key = ?", archiveMetadataDatabaseIDKey).Scan(&id)
	if err != nil {
		return "", err
	}
	if id == "" {
		return "", ErrDatabaseIDMissing
	}
	return id, nil
}
