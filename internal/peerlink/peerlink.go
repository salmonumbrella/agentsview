// ABOUTME: Pairs an hc send command in one session with the message another
// ABOUTME: session received, using only the two transcripts' text and times.
package peerlink

import (
	"context"
	"fmt"
	"slices"
	"time"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
)

// Link is the other side of a message one agent session sent another.
type Link struct {
	SessionID string `json:"session_id"`
	Agent     string `json:"agent"`
	Ordinal   int    `json:"ordinal"`
}

// delivery is the most a send's stored time and its message's may differ, in
// either order: a merged Claude response is stored with its last chunk's time,
// which can be after the message arrived. The value is a judgment, since herdr
// limits neither the script before the send nor the receiver's queue.
const delivery = 10 * time.Minute

// Span names the rows one read returns: the row at Ordinal of SessionID, or
// with no SessionID, the rows timed from From up to To, both whole seconds.
type Span struct {
	SessionID string
	Ordinal   int
	From, To  time.Time
}

// Row is a stored row that can hold one end of a peer message.
type Row struct {
	Link
	Archive   string // the source archive of a replica's session, else empty
	CallIndex int
	At        time.Time
	Body      string // a Bash call's input, or a received message's content
}

// Source reads those rows from one store, skipping trashed sessions and
// history a fork copied. Every replica store is a Source.
type Source interface {
	PeerSends(context.Context, Span) ([]Row, error)
	PeerReceipts(context.Context, Span) ([]Row, error)
}

// Of returns store's own reads for a replica, and SQLite's queries for the
// local archive.
func Of(store db.Store) Source {
	if source, ok := store.(Source); ok {
		return source
	}
	return Local(store.(*db.DB).Reader())
}

// Local reads a local SQLite archive.
func Local(reader db.Reader) Source { return archive{reader} }

// end is one end of a peer message: an hc send command or the message a
// session received.
type end struct {
	Row
	text string
}

// sendsSQL reads the Bash calls that can hold an hc send. It repeats the
// predicate of idx_messages_activity_timestamp so a time range can use it, and
// CROSS JOIN keeps messages as the outer loop.
const sendsSQL = `
	SELECT m.session_id, s.agent, m.ordinal, COALESCE(m.timestamp, ''),
		COALESCE(tc.call_index, 0), tc.input_json
	FROM messages m
	CROSS JOIN tool_calls tc ON tc.message_id = m.id
	CROSS JOIN sessions s ON s.id = m.session_id
	WHERE m.role = 'assistant' AND m.model != '<synthetic>'
		AND m.source_type != 'inherited' AND s.deleted_at IS NULL
		AND tc.category = 'Bash'
		AND instr(tc.input_json, 'hc') > 0 AND instr(tc.input_json, 'send') > 0
		AND `

// receiptsSQL reads received messages. It repeats the predicate of
// idx_messages_peer_timestamp.
const receiptsSQL = `
	SELECT m.session_id, s.agent, m.ordinal, COALESCE(m.timestamp, ''),
		0, m.content
	FROM messages m
	CROSS JOIN sessions s ON s.id = m.session_id
	WHERE m.source_subtype = 'peer_message'
		AND m.source_type != 'inherited' AND s.deleted_at IS NULL
		AND `

const (
	atRow  = `m.session_id = ? AND m.ordinal = ?`
	atTime = `m.timestamp >= ? AND m.timestamp < ?`
)

// finder matches the rows of one store.
type finder struct{ source Source }

// Find returns the other ends of one transcript row: the receivers of the hc
// send commands in the tool call at callIndex, or with a nil callIndex the
// sender of the message received at ordinal. A send and a message link only
// when neither could pair with anything else, so both directions agree.
func Find(
	ctx context.Context, source Source, sessionID string, ordinal int, callIndex *int,
) ([]Link, error) {
	f := finder{source}
	read, match, matchBack := f.receipts, f.sendsExplaining, f.receiptsExplainedBy
	if callIndex != nil {
		read, match, matchBack = f.sends, f.receiptsExplainedBy, f.sendsExplaining
	}
	ends, err := read(ctx, Span{SessionID: sessionID, Ordinal: ordinal})
	if err != nil {
		return nil, err
	}
	if callIndex != nil {
		ends = slices.DeleteFunc(ends, func(e end) bool { return e.CallIndex != *callIndex })
	}
	links := []Link{}
	for _, here := range ends {
		others, err := match(ctx, here)
		if err != nil {
			return nil, err
		}
		if len(others) != 1 {
			continue
		}
		rivals, err := matchBack(ctx, others[0])
		if err != nil {
			return nil, err
		}
		// The reads share no snapshot, so the way back must reach this row.
		if len(rivals) == 1 && rivals[0].Link == here.Link {
			links = append(links, others[0].Link)
		}
	}
	return links, nil
}

// canExplain reports whether send could be how received arrived.
func canExplain(send, received end) bool {
	wait := received.At.Sub(send.At)
	return send.SessionID != received.SessionID && send.Archive == received.Archive &&
		send.text == received.text && wait.Abs() <= delivery
}

func (f finder) sendsExplaining(ctx context.Context, received end) ([]end, error) {
	sends, err := f.sends(ctx, around(received.At))
	return slices.DeleteFunc(sends, func(send end) bool { return !canExplain(send, received) }), err
}

func (f finder) receiptsExplainedBy(ctx context.Context, send end) ([]end, error) {
	receipts, err := f.receipts(ctx, around(send.At))
	return slices.DeleteFunc(receipts, func(received end) bool { return !canExplain(send, received) }), err
}

// around spans the times that can match a row at that time, widened to whole
// seconds.
func around(at time.Time) Span {
	return Span{
		From: at.Add(-delivery).UTC().Truncate(time.Second),
		To:   at.Add(delivery).UTC().Truncate(time.Second).Add(time.Second),
	}
}

func (f finder) sends(ctx context.Context, span Span) ([]end, error) {
	return ends(ctx, f.source.PeerSends, span, parser.HerdrSentTexts)
}

func (f finder) receipts(ctx context.Context, span Span) ([]end, error) {
	return ends(ctx, f.source.PeerReceipts, span, func(content string) []string {
		if text, ok := parser.HerdrPeerText(content); ok {
			return []string{text}
		}
		return nil
	})
}

// ends reads rows and returns one end for each text a row holds.
func ends(
	ctx context.Context, read func(context.Context, Span) ([]Row, error),
	span Span, texts func(string) []string,
) ([]end, error) {
	rows, err := read(ctx, span)
	var found []end
	for _, row := range rows {
		for _, text := range texts(row.Body) {
			found = append(found, end{row, text})
		}
	}
	return found, err
}

// archive reads one local SQLite archive.
type archive struct{ reader db.Reader }

func (a archive) PeerSends(ctx context.Context, span Span) ([]Row, error) {
	return a.rows(ctx, sendsSQL, span)
}

func (a archive) PeerReceipts(ctx context.Context, span Span) ([]Row, error) {
	return a.rows(ctx, receiptsSQL, span)
}

func (a archive) rows(ctx context.Context, query string, span Span) ([]Row, error) {
	where, args := atRow, []any{span.SessionID, span.Ordinal}
	if span.SessionID == "" {
		// Stored timestamps vary in fraction digits, so only a prefix without
		// them compares correctly as text.
		const second = "2006-01-02T15:04:05"
		where, args = atTime, []any{span.From.Format(second), span.To.Format(second)}
	}
	rows, err := a.reader.Query(ctx, query+where, args...)
	if err != nil {
		return nil, fmt.Errorf("querying peer messages: %w", err)
	}
	defer rows.Close()
	var found []Row
	for rows.Next() {
		var r Row
		var timestamp string
		if err := rows.Scan(&r.SessionID, &r.Agent, &r.Ordinal, &timestamp, &r.CallIndex, &r.Body); err != nil {
			return nil, fmt.Errorf("scanning peer message: %w", err)
		}
		at, ok := db.ParseStoredTimestamp(timestamp)
		if !ok {
			continue
		}
		r.At = at
		found = append(found, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading peer messages: %w", err)
	}
	return found, nil
}
