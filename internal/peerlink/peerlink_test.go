package peerlink

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dbtest"
)

// peerRow is a transcript row: a shell call when command is set, otherwise a
// received message.
type peerRow struct {
	session, command, received string
	at                         time.Duration
	inherited                  bool
}

func sends(session string, at time.Duration, text string) peerRow {
	return peerRow{session: session, at: at, command: "hc send t7 " + text}
}

func receives(session string, at time.Duration, text string) peerRow {
	return peerRow{session: session, at: at, received: `<hc from="t3 lead">` + text + `</hc>`}
}

// trashingReader trashes a session just before the third query, which is
// between the reads of the first Find call.
type trashingReader struct {
	db.Reader
	queries int
	trash   func()
}

func (r *trashingReader) Query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if r.queries++; r.queries == 3 {
		r.trash()
	}
	return r.Reader.Query(ctx, query, args...)
}

func TestFind(t *testing.T) {
	t.Parallel()
	const s = time.Second
	for _, tc := range []struct {
		name    string
		rows    []peerRow
		trashed string
		// trashedMidRead is trashed while the first row's links are read.
		trashedMidRead string
		// want maps a row to the rows it links to; other rows link to none.
		want map[int][]int
	}{
		{
			name: "one send and one message",
			rows: []peerRow{sends("lead", 0, "go"), receives("worker", 5*s, "go")},
			want: map[int][]int{0: {1}, 1: {0}},
		},
		{
			name: "receiver stored first",
			rows: []peerRow{receives("worker", 5*s, "go"), sends("lead", 0, "go")},
			want: map[int][]int{0: {1}, 1: {0}},
		},
		{
			name: "two possible senders",
			rows: []peerRow{sends("lead", 0, "go"), sends("other", s, "go"), receives("worker", 5*s, "go")},
		},
		{
			name: "two possible messages",
			rows: []peerRow{sends("lead", 0, "go"), receives("worker", 5*s, "go"), receives("other", 6*s, "go")},
		},
		{
			name: "ok answered with ok",
			rows: []peerRow{
				sends("lead", 0, "ok"), receives("worker", s, "ok"),
				sends("worker", 5*s, "ok"), receives("lead", 6*s, "ok"),
			},
			want: map[int][]int{0: {1}, 1: {0}, 2: {3}, 3: {2}},
		},
		{
			name: "two sends in one call",
			rows: []peerRow{
				sends("lead", 0, "one; hc send t2 two"), receives("worker", s, "one"), receives("other", 2*s, "two"),
			},
			want: map[int][]int{0: {1, 2}, 1: {0}, 2: {0}},
		},
		{
			name: "different text",
			rows: []peerRow{sends("lead", 0, "go"), receives("worker", 5*s, "Go")},
		},
		{
			name: "own session",
			rows: []peerRow{sends("lead", 0, "go"), receives("lead", 5*s, "go")},
		},
		{
			name: "message before the call",
			rows: []peerRow{sends("lead", s, "go"), receives("worker", 0, "go")},
			want: map[int][]int{0: {1}, 1: {0}},
		},
		{
			name: "earlier send of the same text elsewhere",
			rows: []peerRow{
				sends("other", 0, "go"), receives("worker", time.Minute, "go"), sends("lead", time.Minute+s, "go"),
			},
		},
		{
			name: "ten minutes later",
			rows: []peerRow{
				sends("lead", s/2, "go"), receives("worker", 10*time.Minute+s/2, "go"),
			},
			want: map[int][]int{0: {1}, 1: {0}},
		},
		{
			name: "more than ten minutes later",
			rows: []peerRow{sends("lead", 0, "go"), receives("worker", 10*time.Minute+time.Millisecond, "go")},
		},
		{
			name:    "trashed sender",
			rows:    []peerRow{sends("lead", 0, "go"), sends("other", s, "go"), receives("worker", 5*s, "go")},
			trashed: "other",
			want:    map[int][]int{0: {2}, 2: {0}},
		},
		{
			name:           "sender replaced between reads",
			rows:           []peerRow{sends("lead", 0, "go"), sends("other", s, "go"), receives("worker", 5*s, "go")},
			trashedMidRead: "lead",
			want:           map[int][]int{1: {2}, 2: {1}},
		},
		{
			name: "history a fork copied",
			rows: []peerRow{
				sends("lead", 0, "go"),
				{session: "fork", command: "hc send t7 go", inherited: true},
				receives("worker", 5*s, "go"),
			},
			want: map[int][]int{0: {2}, 2: {0}},
		},
		{
			name: "launch task",
			rows: []peerRow{
				sends("lead", 0, "go"),
				{session: "worker", at: s, received: `<hc from="t3" reach="hc send t3 when done or stuck">go</hc>`},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d := dbtest.OpenTestDB(t)
			start := time.Date(2026, 10, 1, 10, 0, 0, 0, time.UTC)
			ordinals := map[string]int{}
			links := make([]Link, len(tc.rows))
			for i, row := range tc.rows {
				if _, ok := ordinals[row.session]; !ok {
					dbtest.SeedSession(t, d, row.session, "p")
				}
				links[i] = Link{SessionID: row.session, Agent: "claude", Ordinal: ordinals[row.session]}
				ordinals[row.session]++
				msg := db.Message{
					SessionID: row.session, Ordinal: links[i].Ordinal, Role: "user", Content: row.received,
					IsSystem: true, SourceSubtype: "peer_message",
				}
				if row.command != "" {
					msg = db.Message{SessionID: row.session, Ordinal: links[i].Ordinal, Role: "assistant", HasToolUse: true}
					msg.ToolCalls = []db.ToolCall{{
						SessionID: row.session, ToolName: "Bash", Category: "Bash",
						InputJSON: fmt.Sprintf(`{"command":%q}`, row.command),
					}}
				}
				msg.Timestamp = start.Add(row.at).Format(time.RFC3339Nano)
				if row.inherited {
					msg.SourceType = "inherited"
				}
				require.NoError(t, d.InsertMessages(t.Context(), []db.Message{msg}))
			}
			if tc.trashed != "" {
				require.NoError(t, d.SoftDeleteSession(t.Context(), tc.trashed))
			}
			reader := d.Reader()
			if tc.trashedMidRead != "" {
				reader = &trashingReader{Reader: reader, trash: func() {
					require.NoError(t, d.SoftDeleteSession(t.Context(), tc.trashedMidRead))
				}}
			}

			for i, row := range tc.rows {
				var callIndex *int
				if row.command != "" {
					callIndex = new(0)
				}
				want := []Link{}
				for _, other := range tc.want[i] {
					want = append(want, links[other])
				}
				got, err := Find(t.Context(), reader, row.session, links[i].Ordinal, callIndex)
				require.NoError(t, err)
				assert.Equal(t, want, got, "row %d", i)
			}
		})
	}
}

func TestQueriesSearchByTime(t *testing.T) {
	t.Parallel()
	d := dbtest.OpenTestDB(t)
	for query, index := range map[string]string{
		sendsSQL:    "idx_messages_activity_timestamp",
		receiptsSQL: "idx_messages_peer_timestamp",
	} {
		rows, err := d.Reader().Query(t.Context(), "EXPLAIN QUERY PLAN "+query+atTime,
			"2026-10-01T10:00:00", "2026-10-01T10:10:01")
		require.NoError(t, err)
		defer rows.Close()
		var plan []string
		for rows.Next() {
			var id, parent, unused int
			var detail string
			require.NoError(t, rows.Scan(&id, &parent, &unused, &detail))
			plan = append(plan, detail)
		}
		require.NoError(t, rows.Err())
		require.NotEmpty(t, plan)
		assert.Equal(t, "SEARCH m USING INDEX "+index+" (timestamp>? AND timestamp<?)", plan[0])
	}
}
