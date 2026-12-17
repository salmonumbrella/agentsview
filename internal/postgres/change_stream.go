package postgres

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"strconv"
	"strings"
	"time"

	"go.kenn.io/agentsview/internal/activity"
	"go.kenn.io/agentsview/internal/db"
)

// A log position with no session has consumed the entire revision. Within
// a commit, the session ID breaks ties between rows with the same stamp.
type hubChangePosition struct {
	Version  int    `json:"version"`
	Kind     string `json:"kind"`
	Journal  string `json:"journal"`
	Phase    string `json:"phase"`
	Revision int64  `json:"revision,string"`
	Session  string `json:"session"`
}

func (p hubChangePosition) encode() (string, error) {
	data, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(data), nil
}

func (head hubChangePosition) resume(cursor string) (hubChangePosition, bool) {
	start := head
	start.Phase, start.Revision = "base", 0
	var p hubChangePosition
	data, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil || json.Unmarshal(data, &p, json.RejectUnknownMembers(true)) != nil ||
		p.Version != head.Version || p.Kind != head.Kind || p.Journal != head.Journal ||
		p.Revision < 0 || p.Revision > head.Revision || strings.ContainsRune(p.Session, 0) {
		return start, false
	}
	// A truncated tuple (especially a missing session) must never turn
	// a partial commit into a fully consumed one.
	if encoded, err := p.encode(); err != nil || encoded != cursor {
		return start, false
	}
	if p.Phase == "base" && p.Revision == 0 && p.Session != "" ||
		p.Phase == "log" && (p.Revision > 0 || p.Session == "") {
		return p, true
	}
	return start, false
}

// Probe both relations before starting SSE, including on an empty hub.
// LIMIT 0 checks permissions and takes relation locks without scanning data.
func hubChangeHead(ctx context.Context, q storeExecutor) (hubChangePosition, error) {
	head := hubChangePosition{Version: 1, Kind: "hub-sessions", Phase: "log"}
	// Keep this list aligned with the columns used by the replay query below.
	_, err := q.ExecContext(ctx, `SELECT c.session_id, c.revision, s.id, s.machine, s.agent,
		s.is_automated, s.relationship_type, s.started_at, s.ended_at, s.created_at,
		s.message_count, s.deleted_at FROM usage_session_changes c, sessions s LIMIT 0`)
	if err == nil {
		var oid sql.NullInt64
		err = q.QueryRowContext(ctx, `SELECT revision, to_regclass('usage_session_changes')::oid
			FROM (`+usageChangeRevisionQuery+`) AS head(revision)`, strconv.Itoa(usageChangeJournalVersionPG)).Scan(&head.Revision, &oid)
		if err == nil && !oid.Valid {
			return head, db.ErrUsageSourceUnavailable
		}
		head.Journal = strconv.FormatInt(oid.Int64, 10)
	}
	if isUndefinedTable(err) || isInsufficientPrivilege(err) || errors.Is(err, sql.ErrNoRows) {
		return head, db.ErrUsageSourceUnavailable
	}
	return head, err
}

// ReadChangeStreamHead identifies this hub's journal and its latest commit.
func (s *Store) ReadChangeStreamHead(ctx context.Context) (db.ChangeStreamHead, error) {
	if s.cockroach {
		return db.ChangeStreamHead{}, db.ErrUsageSourceUnavailable
	}
	head, err := hubChangeHead(ctx, s.pg)
	if err != nil {
		return db.ChangeStreamHead{}, err
	}
	cursor, err := head.encode()
	return db.ChangeStreamHead{DatabaseID: head.Journal, Head: cursor}, err
}

// ReadChangeStream returns current session state, coalesced by the journal.
// The deferred stamp serializes commits. Reading the head and rows from
// one snapshot lets a drained page advance straight to that head.
func (s *Store) ReadChangeStream(ctx context.Context, cursor string, _ *db.ChangeStreamUsageCache) (db.ChangeStreamBatch, error) {
	var batch db.ChangeStreamBatch
	if s.cockroach {
		return batch, db.ErrUsageSourceUnavailable
	}
	tx, err := s.beginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return batch, err
	}
	defer func() { _ = tx.Rollback() }()
	head, err := hubChangeHead(ctx, tx)
	if err != nil {
		return batch, err
	}
	pos, ok := head.resume(cursor)
	batch.DatabaseID = head.Journal
	batch.Sessions = []db.ChangeStreamSession{}
	batch.Messages = []db.ChangeStreamMessage{}
	if ok {
		batch.From = cursor
		if pos == head {
			batch.To = cursor
			return batch, tx.Commit()
		}
	}

	// Sessions from before journal installation sort first. If one gains
	// a stamp during replay it moves into the log, even after a hard delete.
	var baseAfter, logAfter string
	if pos.Phase == "base" {
		baseAfter = pos.Session
	} else {
		logAfter = pos.Session
	}
	rows, err := tx.QueryContext(ctx, `
		WITH page AS (
			(SELECT id AS session_id, 0::bigint AS revision FROM sessions s
			 WHERE $1 AND id > $2 AND NOT EXISTS (
				SELECT 1 FROM usage_session_changes c WHERE c.session_id=s.id)
			 ORDER BY id LIMIT $5)
			UNION ALL
			(SELECT session_id, revision FROM usage_session_changes
			 WHERE session_id <> '' AND revision >= $3 AND
				(revision > $3 OR ($4 <> '' AND session_id > $4))
			 ORDER BY revision,session_id LIMIT $5)
			ORDER BY revision,session_id LIMIT $5
		)
		SELECT p.session_id,p.revision,s.id IS NULL,s.machine,COALESCE(s.agent,''),
			COALESCE(s.is_automated,false),COALESCE(s.relationship_type='subagent',false),
			s.started_at,`+pgSidebarActivityExprS+`,COALESCE(s.message_count,0)
		FROM page p LEFT JOIN sessions s ON s.id=p.session_id AND s.deleted_at IS NULL
		ORDER BY p.revision,p.session_id`, pos.Phase == "base", baseAfter, pos.Revision, logAfter, db.MaxSessionLimit+1)
	if err != nil {
		return batch, err
	}
	defer rows.Close()
	for rows.Next() {
		if len(batch.Sessions) == db.MaxSessionLimit {
			batch.More = true
			break
		}
		session, revision, err := scanHubChange(rows)
		if err != nil {
			return batch, err
		}
		pos.Revision = revision
		batch.Sessions = append(batch.Sessions, session)
		pos.Session = session.SessionID
		if pos.Revision > 0 {
			pos.Phase = "log"
		}
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return batch, err
	}
	if !batch.More {
		pos = head
	}
	// An initial empty replay sends ready and heartbeats only.
	batch.Reset = !ok && (cursor != "" || len(batch.Sessions) > 0)
	batch.To, err = pos.encode()
	if err != nil {
		return batch, err
	}
	return batch, tx.Commit()
}

func scanHubChange(rows *sql.Rows) (db.ChangeStreamSession, int64, error) {
	var session db.ChangeStreamSession
	var revision int64
	var meta activity.SessionMeta
	var started, last *time.Time
	err := rows.Scan(&session.SessionID, &revision, &session.Deleted, &session.MachineID,
		&meta.Agent, &meta.IsAutomated, &meta.IsSubagent, &started, &last, &session.MessageCount)
	if err != nil || session.Deleted {
		return session, revision, err
	}
	session.Agent = meta.Agent
	session.Automation = meta.ActivityCategory()
	if started != nil {
		session.StartedAt = new(FormatISO8601(*started))
	}
	if last != nil {
		session.LastActivityAt = new(FormatISO8601(*last))
	}
	return session, revision, nil
}
