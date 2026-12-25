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

// end is one end of a peer message: an hc send command or the message a
// session received.
type end struct {
	Link
	callIndex int
	at        time.Time
	text      string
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

// archive reads one local SQLite archive.
type archive struct{ reader db.Reader }

// Find returns the other ends of one transcript row: the receivers of the hc
// send commands in the tool call at callIndex, or with a nil callIndex the
// sender of the message received at ordinal. A send and a message link only
// when neither could pair with anything else, so both directions agree.
func Find(
	ctx context.Context, reader db.Reader, sessionID string, ordinal int, callIndex *int,
) ([]Link, error) {
	a := archive{reader}
	read, match, matchBack := a.receipts, a.sendsExplaining, a.receiptsExplainedBy
	if callIndex != nil {
		read, match, matchBack = a.sends, a.receiptsExplainedBy, a.sendsExplaining
	}
	ends, err := read(ctx, atRow, sessionID, ordinal)
	if err != nil {
		return nil, err
	}
	if callIndex != nil {
		ends = slices.DeleteFunc(ends, func(e end) bool { return e.callIndex != *callIndex })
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
	wait := received.at.Sub(send.at)
	return send.SessionID != received.SessionID && send.text == received.text &&
		wait.Abs() <= delivery
}

func (a archive) sendsExplaining(ctx context.Context, received end) ([]end, error) {
	from, to := timeRange(received.at.Add(-delivery), received.at.Add(delivery))
	sends, err := a.sends(ctx, atTime, from, to)
	return slices.DeleteFunc(sends, func(send end) bool { return !canExplain(send, received) }), err
}

func (a archive) receiptsExplainedBy(ctx context.Context, send end) ([]end, error) {
	from, to := timeRange(send.at.Add(-delivery), send.at.Add(delivery))
	receipts, err := a.receipts(ctx, atTime, from, to)
	return slices.DeleteFunc(receipts, func(received end) bool { return !canExplain(send, received) }), err
}

// timeRange widens a range to whole seconds. Stored timestamps vary in
// fraction digits, so only a prefix without them compares correctly as text.
func timeRange(from, to time.Time) (string, string) {
	const second = "2006-01-02T15:04:05"
	return from.UTC().Format(second), to.UTC().Add(time.Second).Format(second)
}

func (a archive) sends(ctx context.Context, where string, args ...any) ([]end, error) {
	return a.ends(ctx, sendsSQL+where, parser.HerdrSentTexts, args...)
}

func (a archive) receipts(ctx context.Context, where string, args ...any) ([]end, error) {
	return a.ends(ctx, receiptsSQL+where, func(content string) []string {
		if text, ok := parser.HerdrPeerText(content); ok {
			return []string{text}
		}
		return nil
	}, args...)
}

// ends runs a query and returns one end for each text a row holds.
func (a archive) ends(
	ctx context.Context, query string, texts func(string) []string, args ...any,
) ([]end, error) {
	rows, err := a.reader.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("querying peer messages: %w", err)
	}
	defer rows.Close()
	var found []end
	for rows.Next() {
		var e end
		var timestamp, body string
		if err := rows.Scan(&e.SessionID, &e.Agent, &e.Ordinal, &timestamp, &e.callIndex, &body); err != nil {
			return nil, fmt.Errorf("scanning peer message: %w", err)
		}
		at, ok := db.ParseStoredTimestamp(timestamp)
		if !ok {
			continue
		}
		e.at = at
		for _, text := range texts(body) {
			e.text = text
			found = append(found, e)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading peer messages: %w", err)
	}
	return found, nil
}
