package db

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"go.kenn.io/agentsview/internal/secrets"
)

// SessionDigest is historical evidence from one revision of an ended session.
type SessionDigest struct {
	TranscriptRevision   string `json:"transcript_revision"`
	CoversThroughOrdinal int    `json:"covers_through_ordinal"`
	Source               string `json:"source"`
	Body                 string `json:"body"`
	CreatedAt            string `json:"created_at"`
}

// Even a server allowed to extract candidate findings cannot summarize them.
func (db *DB) digestIneligible() (string, []any) {
	predicate, args := extractSessionIneligibleSQL(false, db.extractProjectScope())
	return predicate + ` OR s.user_message_count <= 1
        OR COALESCE(s.ended_at, '') = ''
        OR s.secrets_rules_version <> ?
        OR s.transcript_revision <> d.transcript_revision`, append(args, secrets.RulesVersion())
}

// SessionDigest hides obsolete or ineligible output before the scheduler catches up.
func (db *DB) SessionDigest(ctx context.Context, id string) (*SessionDigest, error) {
	if db.ArchiveContent().UsageOnly() {
		return nil, nil
	}
	predicate, args := db.digestIneligible()
	var d SessionDigest
	err := db.getReader().QueryRowContext(ctx, `
        SELECT d.transcript_revision, d.covers_through_ordinal, d.source, d.body, d.created_at
        FROM session_digests d JOIN sessions s ON s.id = d.session_id
        WHERE d.session_id = ? AND NOT (`+predicate+")", append([]any{id}, args...)...).Scan(
		&d.TranscriptRevision, &d.CoversThroughOrdinal, &d.Source, &d.Body, &d.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) || (err != nil && db.ReadOnly() && strings.Contains(err.Error(), "no such table: session_digests")) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &d, nil
}

// StoreSessionDigest checks the same snapshot as unit commits inside the write transaction.
func (db *DB) StoreSessionDigest(ctx context.Context, s *Session, through int, source, body string) error {
	if err := db.requireWritable(); err != nil {
		return err
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	tx, err := db.getWriter().Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := db.verifyExtractSessionGuardTx(ctx, tx, ExtractSessionGuard{
		SessionID: s.ID, ScanVersions: []string{secrets.RulesVersion()}, MessageCount: s.MessageCount,
		TranscriptRevision: s.TranscriptRevision, LocalModifiedAt: s.LocalModifiedAt, EndedAt: s.EndedAt,
	}); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
        INSERT INTO session_digests (
            session_id, transcript_revision, covers_through_ordinal, source, body
        )
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(session_id) DO UPDATE SET
            transcript_revision = excluded.transcript_revision,
            covers_through_ordinal = excluded.covers_through_ordinal,
            source = excluded.source,
            body = excluded.body,
            created_at = excluded.created_at`, s.ID, s.TranscriptRevision, through, source, body)
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (db *DB) reconcileSessionDigests(ctx context.Context, tx *sql.Tx, since time.Time) error {
	q, args := db.reconcileSessionDigestsQuery(since)
	_, err := tx.ExecContext(ctx, q, args...)
	return err
}

func (db *DB) reconcileSessionDigestsQuery(since time.Time) (string, []any) {
	predicate, args := db.digestIneligible()
	from := "sessions s JOIN session_digests d ON d.session_id = s.id"
	if !since.IsZero() {
		from = "sessions s INDEXED BY idx_sessions_local_modified CROSS JOIN session_digests d ON d.session_id = s.id"
	}
	q := `DELETE FROM session_digests WHERE session_id IN (
        SELECT s.id FROM ` + from + `
        WHERE (` + predicate + ")"
	if !since.IsZero() {
		q += " AND s.local_modified_at >= ?"
		args = append(args, since.UTC().Format(extractTimeLayout))
	}
	return q + ")", args
}
