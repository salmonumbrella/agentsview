package db

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"fmt"
	"time"

	"go.kenn.io/agentsview/internal/dream"
	"go.kenn.io/agentsview/internal/friction"
	"go.kenn.io/agentsview/internal/stringutil"
)

const (
	dreamTextRunes = 2000
	dreamOrdinals  = 32
)

// DreamCandidates reads one consistent archive snapshot and releases the
// connection before the caller contacts the provider. Return one extra
// candidate so the runner can mark an incomplete day.
func (db *DB) DreamCandidates(ctx context.Context, machine string, start, end time.Time) ([]dream.Candidate, error) {
	if err := db.requireWritable(); err != nil {
		return nil, err
	}
	if db.WriterClosed() {
		return nil, ErrWriterClosed
	}
	if err := db.requireDerivedTextStorage("dream digests"); err != nil {
		return nil, err
	}
	machine, err := db.DreamMachine(ctx, machine)
	if err != nil {
		return nil, err
	}
	release, err := db.acquireBulkRead(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	tx, err := db.BeginReadTx(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	sessions, err := dreamSessions(ctx, tx, machine, start, end)
	if err != nil || len(sessions) == 0 {
		return nil, err
	}
	patterns, err := dreamPatterns(ctx, tx, start, end, sessions)
	if err != nil {
		return nil, fmt.Errorf("reading dream friction signals: %w", err)
	}
	const limit = dream.MaxCandidates + 1
	out := make([]dream.Candidate, 0, len(sessions))
	for _, s := range sessions {
		s.Ordinals, err = dreamBoundaries(ctx, tx, s.SessionID)
		if err != nil {
			return nil, err
		}
		out = append(out, s)
		for _, p := range patterns[s.SessionID] {
			if len(out) == limit {
				break
			}
			out = append(out, p.Candidate)
		}
		if len(out) < limit {
			entries, err := dreamRecall(ctx, tx, s, limit-len(out))
			if err != nil {
				return nil, err
			}
			out = append(out, entries...)
		}
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

// Match the indexed Friction activity expression. RFC3339 offsets require
// a widened lexical range followed by an exact comparison of instants.
const dreamSessionsSQL = `
 SELECT id,project,agent,substr(COALESCE(display_name,''),1,?),
        COALESCE(NULLIF(ended_at,''), NULLIF(started_at,''))
 FROM sessions
 WHERE machine=? AND deleted_at IS NULL
   AND COALESCE(NULLIF(ended_at,''), NULLIF(started_at,'')) >= ?
   AND COALESCE(NULLIF(ended_at,''), NULLIF(started_at,'')) < ?
 ORDER BY id`

func dreamSessions(ctx context.Context, tx *sql.Tx, machine string, start, end time.Time) ([]dream.Candidate, error) {
	rows, err := tx.QueryContext(ctx, dreamSessionsSQL, dreamTextRunes+1, machine,
		start.Add(-24*time.Hour).UTC().Format(time.RFC3339), end.Add(24*time.Hour).UTC().Format(time.RFC3339))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dream.Candidate
	for rows.Next() {
		var id, project, agent, title, last string
		if err := rows.Scan(&id, &project, &agent, &title, &last); err != nil {
			return nil, err
		}
		ts, err := parseTimestamp(last)
		if err != nil || ts.Before(start) || !ts.Before(end) {
			continue
		}
		text := fmt.Sprintf("Project: %s\nAgent: %s\nTitle: %s", project, agent, title)
		out = append(out, dream.Candidate{
			ID: "session:" + id, Kind: "session", SessionID: id, Project: project,
			Text: stringutil.TruncateRunes(text, dreamTextRunes-1, "…"),
		})
		if len(out) > dream.MaxCandidates {
			break
		}
	}
	return out, rows.Err()
}

type dreamPattern struct {
	dream.Candidate
	count       int
	fingerprint string
}

// Friction and Dream can use different time zones. Include neighboring
// dates and join each session to its actual frozen membership.
// The frozen snapshot records display labels, not owner IDs. Use membership
// and the selected session IDs instead. Text, labels and tool names only
// enter the local fingerprint calculation, never the candidate text.
func dreamPatterns(ctx context.Context, tx *sql.Tx, start, end time.Time, sessions []dream.Candidate) (map[string][]*dreamPattern, error) {
	projects := make(map[string]string, len(sessions))
	for _, s := range sessions {
		projects[s.SessionID] = s.Project
	}
	selected, err := json.Marshal(projects)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, `
  SELECT m.subject_id, j.value->>'kind', COALESCE(j.value->>'detector',j.value->>'kind'), j.value->>'ordinal',
         j.value->>'text', j.value->>'label', j.value->>'tool_name'
  FROM friction_digests d CROSS JOIN json_each(d.snapshot_json,'$.signals') j
  JOIN friction_digest_sessions m ON m.subject_id=j.value->>'subject_id' AND m.date=d.date
  WHERE d.date BETWEEN ? AND ? AND m.subject_kind='session' AND j.value->>'subject_kind'='session'
    AND m.subject_id IN (SELECT key FROM json_each(?))
  ORDER BY d.date,j.key`,
		start.UTC().Add(-24*time.Hour).Format(time.DateOnly),
		end.UTC().Add(24*time.Hour).Format(time.DateOnly), string(selected))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	bySession := make(map[string][]*dreamPattern)
	groups := make(map[string]*dreamPattern)
	type projectPattern struct{ project, fingerprint string }
	sessionCounts := make(map[projectPattern]int)
	for rows.Next() {
		var sig friction.Signal
		var text, label, tool sql.NullString
		if err := rows.Scan(&sig.SubjectID, &sig.Kind, &sig.Detector, &sig.Ordinal, &text, &label, &tool); err != nil {
			return nil, err
		}
		project := projects[sig.SubjectID]
		sig.Text, sig.Label, sig.ToolName = text.String, label.String, tool.String
		key := projectPattern{project, sig.Fingerprint()}
		id := "friction:" + sig.SubjectID + ":" + key.fingerprint
		p := groups[id]
		if p == nil {
			if len(bySession[sig.SubjectID]) > dream.MaxCandidates {
				continue
			}
			sessionCounts[key]++
			p = &dreamPattern{fingerprint: key.fingerprint, Candidate: dream.Candidate{
				ID: id, Kind: "friction", SessionID: sig.SubjectID, Project: project, Text: sig.Detector,
			}}
			groups[id] = p
			bySession[sig.SubjectID] = append(bySession[sig.SubjectID], p)
		}
		p.count++
		if sig.Ordinal != nil && len(p.Ordinals) < dreamOrdinals {
			p.Ordinals = append(p.Ordinals, *sig.Ordinal)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, p := range groups {
		n := sessionCounts[projectPattern{p.Project, p.fingerprint}]
		p.Text = fmt.Sprintf("%s (occurrences in session=%d, matching project sessions=%d)", p.Text, p.count, n)
	}
	return bySession, nil
}

func dreamBoundaries(ctx context.Context, tx *sql.Tx, id string) ([]int, error) {
	rows, err := tx.QueryContext(ctx, `SELECT ordinal FROM messages
  WHERE session_id=? AND is_compact_boundary=1 ORDER BY ordinal LIMIT ?`, id, dreamOrdinals)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ordinals []int
	for rows.Next() {
		var n int
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		ordinals = append(ordinals, n)
	}
	return ordinals, rows.Err()
}

func dreamRecall(ctx context.Context, tx *sql.Tx, s dream.Candidate, limit int) ([]dream.Candidate, error) {
	rows, err := tx.QueryContext(ctx, `SELECT id,substr(title || char(10) || body,1,?)
  FROM recall_entries INDEXED BY idx_recall_entries_source_session
  WHERE source_session_id=? AND status='accepted' AND provenance_ok=1
  ORDER BY id LIMIT ?`, dreamTextRunes+1, s.SessionID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []dream.Candidate
	for rows.Next() {
		var id, text string
		if err := rows.Scan(&id, &text); err != nil {
			return nil, err
		}
		out = append(out, dream.Candidate{ID: "recall:" + id, Kind: "recall", SessionID: s.SessionID, Project: s.Project,
			Text: stringutil.TruncateRunes(text, dreamTextRunes-1, "…")})
	}
	return out, rows.Err()
}
