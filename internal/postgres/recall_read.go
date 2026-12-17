package postgres

import (
	"context"
	"database/sql"
	"slices"
	"strings"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/recall"
)

// DetectRecallAvailability runs at open for both pg serve and direct readers.
// An older hub or a role missing SELECT must not advertise Recall.
func (s *Store) DetectRecallAvailability(ctx context.Context) {
	_, err := s.pg.ExecContext(ctx, `SELECT r.*, e.* FROM recall_entries r
		JOIN recall_evidence e ON e.entry_id = r.id LIMIT 0`)
	s.runtimeState().recallAvailable.Store(err == nil)
}

func (s *Store) ServesRecallReads() bool {
	return s.runtimeState().recallAvailable.Load()
}

// Keep candidate selection and evidence hydration on the same snapshot,
// including when a concurrent push rebinds an ID to another session.
type recallReader struct{ *sql.Tx }

func (s *Store) recallSnapshot(ctx context.Context) (recallReader, error) {
	if !s.ServesRecallReads() {
		return recallReader{}, db.ErrReadOnly
	}
	tx, err := s.beginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	return recallReader{tx}, err
}

func (s *Store) GetRecallEntry(ctx context.Context, id string) (*db.RecallEntry, error) {
	r, err := s.recallSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = r.Rollback() }()
	b := db.NewQueryBuilder(db.PostgresQueryDialect(), 0)
	entries, err := b.ReadRecallEntries(ctx, r, "id = "+b.Add(id))
	if err != nil || len(entries) == 0 {
		return nil, err
	}
	return &entries[0], nil
}

func (s *Store) ListRecallEntries(ctx context.Context, q db.RecallQuery) ([]db.RecallEntry, error) {
	if err := db.ValidateRecallQuery(q); err != nil {
		return nil, err
	}
	r, err := s.recallSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = r.Rollback() }()
	return r.ListRecallEntries(ctx, db.NormalizeRecallQuery(q))
}

func (s *Store) QueryRecallEntries(ctx context.Context, q db.RecallQuery) (db.RecallPage, error) {
	if err := db.ValidateRecallQuery(q); err != nil {
		return db.RecallPage{}, err
	}
	q = db.NormalizeRecallQuery(q)
	r, err := s.recallSnapshot(ctx)
	if err != nil {
		return db.RecallPage{}, err
	}
	defer func() { _ = r.Rollback() }()
	if q.Mode == db.RecallQueryModeLexical {
		return db.QueryRecallEntriesLexical(ctx, r, q)
	}
	return s.queryRecallSemantic(ctx, r, q)
}

func (r recallReader) ListRecallEntriesByIDs(ctx context.Context, q db.RecallQuery, ids []string) ([]db.RecallEntry, error) {
	b := db.NewQueryBuilder(db.PostgresQueryDialect(), 0)
	return b.ReadRecallEntries(ctx, r, b.RecallEntryWhere(q)+" AND id = ANY("+b.Add(ids)+")")
}

func (r recallReader) ListRecallEntries(ctx context.Context, q db.RecallQuery) ([]db.RecallEntry, error) {
	b := db.NewQueryBuilder(db.PostgresQueryDialect(), 0)
	return b.ReadRecallEntries(ctx, r, b.RecallListClause(q))
}

func (r recallReader) ListRecallEntriesForTemporalRanking(ctx context.Context, q db.RecallQuery) ([]db.RecallEntry, error) {
	b := db.NewQueryBuilder(db.PostgresQueryDialect(), 0)
	return b.ReadRecallEntries(ctx, r, b.RecallEntryWhere(q)+" ORDER BY updated_at DESC, id ASC")
}

func (r recallReader) ListRecallMetadataCandidates(ctx context.Context, q db.RecallQuery, terms []string) ([]db.RecallEntry, error) {
	if len(terms) == 0 {
		return nil, nil
	}
	b := db.NewQueryBuilder(db.PostgresQueryDialect(), 0)
	return b.ReadRecallEntries(ctx, r, b.RecallMetadataClause(q, terms))
}

func (r recallReader) ListRecallEntryTextCandidates(ctx context.Context, q db.RecallQuery) ([]db.RecallEntry, error) {
	terms := recall.ScoringQueryTerms(q.Text)
	if len(terms) == 0 {
		return nil, nil
	}
	b := db.NewQueryBuilder(db.PostgresQueryDialect(), 0)
	where := b.RecallEntryWhere(q)
	var direct, evidence []string
	for _, term := range terms {
		direct = append(direct, b.ContainsPredicate("title || ' ' || body || ' ' || trigger", term))
		evidence = append(evidence, b.ContainsPredicate("e.snippet", term))
	}
	where += " AND (" + strings.Join(direct, " OR ") +
		" OR EXISTS (SELECT 1 FROM recall_evidence e WHERE e.entry_id = recall_entries.id AND (" +
		strings.Join(evidence, " OR ") + ")))"
	entries, err := b.ReadRecallEntries(ctx, r, where)
	if err != nil {
		return nil, err
	}
	// ILIKE narrows the scan. Keep only whole tokens for the ranker's
	// document frequencies. PostgreSQL has no equivalent of Porter FTS5.
	return slices.DeleteFunc(entries, func(m db.RecallEntry) bool {
		text := m.Title + " " + m.Body + " " + m.Trigger
		for _, term := range terms {
			if recall.HasToken(text, term) {
				return false
			}
			for _, e := range m.Evidence {
				if recall.HasToken(e.Snippet, term) {
					return false
				}
			}
		}
		return true
	}), nil
}
