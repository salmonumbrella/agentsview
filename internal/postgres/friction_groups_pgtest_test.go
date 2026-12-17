//go:build pgtest

package postgres

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/ingest"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/storage"
)

func TestPGFrictionGroupsIncrementalUpgrade(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pgURL := testPGSchemaURL(t, "agentsview")
	local := testDB(t)
	pusher, err := New(ctx, pgURL, "agentsview", local, "machine-friction-groups", true, storage.PusherOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = pusher.Close() })

	const oldVersion = "friction-v2"
	second := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	ids := []string{"groups-a", "groups-b"}
	offsets := []time.Duration{time.Nanosecond, 999 * time.Nanosecond}
	for i, id := range ids {
		seedFrictionSession(t, local, id)
		require.NoError(t, local.InsertMessages(ctx, []db.Message{
			frictionGroupMessage(id, "src/item.ts", 1, 17+i, 1, second.Add(offsets[i])),
		}))
		u := computePushFriction(t, local, id)
		require.Len(t, u.Findings, 1)
		u.Findings[0].RulesVersion, u.Findings[0].ErrorGroupKey = oldVersion, nil
		u.RulesVersion, u.Hash = oldVersion, db.FrictionHash(u.Findings, oldVersion)
		require.NoError(t, local.UpdateSessionSignals(ctx, id, db.SessionSignalUpdate{Friction: &u}))
	}
	first, err := pusher.Push(ctx, false, nil)
	require.NoError(t, err)
	require.Equal(t, 2, first.SessionsPushed)

	_, err = pusher.pg.ExecContext(ctx, `ALTER TABLE friction_findings DROP COLUMN error_group_key`)
	require.NoError(t, err)
	assert.False(t, pushSchemaCurrent(ctx, pusher.pg))
	store, err := NewStore(ctx, pgURL, "agentsview", true)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	_, err = store.FrictionErrorGroups(ctx, "error", "", 100)
	require.ErrorIs(t, err, db.ErrFrictionGroupsUnavailable)
	legacy, _, err := store.ListFrictionFindings(ctx, db.FrictionFindingFilter{Kind: "error"})
	require.NoError(t, err)
	require.Len(t, legacy, 2)

	// The writable preparer migrates the replica, while a read of old rows
	// reports pending coverage instead of grouping empty keys together.
	require.NoError(t, EnsureSchema(ctx, pusher.pg, "agentsview"))
	pending, err := store.FrictionErrorGroups(ctx, "error", "", 100)
	require.NoError(t, err)
	assert.Empty(t, pending, "old rows stay pending until the next push")
	for _, id := range ids {
		u := computePushFriction(t, local, id)
		require.NoError(t, local.UpdateSessionSignals(ctx, id, db.SessionSignalUpdate{Friction: &u}))
	}
	next, err := pusher.Push(ctx, false, nil)
	require.NoError(t, err)
	require.Equal(t, 2, next.SessionsPushed)
	want, err := local.FrictionErrorGroups(ctx, "error", "", 100)
	require.NoError(t, err)
	require.Len(t, want, 1)
	assert.Equal(t, 2, want[0].OccurrenceCount)
	assert.Equal(t, 2, want[0].SessionCount)
	got, err := store.FrictionErrorGroups(ctx, "error", "", 100)
	require.NoError(t, err)
	assert.Equal(t, want, got)
	repeated, err := pusher.Push(ctx, false, nil)
	require.NoError(t, err)
	assert.Zero(t, repeated.SessionsPushed)
}

func frictionGroupText(file string, line int) string {
	return fmt.Sprintf("%s:%d:3: error TS2304: Cannot find name 'item'.", file, line)
}

func frictionGroupMessage(session, file string, ordinal, line, calls int, at time.Time) db.Message {
	m := db.Message{SessionID: session, Ordinal: ordinal, Role: "assistant", Timestamp: at.Format(time.RFC3339Nano)}
	for i := range calls {
		text := frictionGroupText(file, line+i)
		m.ToolCalls = append(m.ToolCalls, db.ToolCall{
			ToolName: "Bash", Category: "Bash", ResultContent: text,
			ResultEvents: []db.ToolResultEvent{{Source: "tool_result", Status: "errored", Content: text}},
		})
	}
	return m
}

func computePushFriction(t *testing.T, archive *db.DB, id string) db.SessionFrictionUpdate {
	t.Helper()
	s, err := archive.GetSessionFull(t.Context(), id)
	require.NoError(t, err)
	require.NotNil(t, s)
	msgs, ok, err := archive.GetFrictionMessages(t.Context(), id)
	require.NoError(t, err)
	require.True(t, ok)
	u, err := ingest.ComputeSessionFriction(*s, msgs, nil, ingest.FrictionOptions{})
	require.NoError(t, err)
	return u
}

func TestPGCorrectionGroupsOnReview(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pgURL := testPGSchemaURL(t, "agentsview")
	local := testDB(t)
	pusher, err := New(ctx, pgURL, "agentsview", local, "machine-replies", true, storage.PusherOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = pusher.Close() })
	ids := []string{"reply-a", "reply-b"}
	for i, text := range []string{"no, use pnpm not npm", "NO, use  pnpm not npm!"} {
		id := ids[i]
		seedFrictionSession(t, local, id)
		at := time.Date(2026, 1, 1, 0, 0, i, 0, time.UTC)
		require.NoError(t, local.InsertMessages(ctx, []db.Message{
			{SessionID: id, Role: "assistant", Ordinal: 1, Content: "Running npm."},
			{SessionID: id, Role: "user", Ordinal: 2, Content: text, Timestamp: at.Format(time.RFC3339)},
			frictionGroupMessage(id, "src/item.ts", 3, 17+i, 1, at),
		}))
		u := computePushFriction(t, local, id)
		require.NotEmpty(t, u.Findings)
		require.NotNil(t, u.Findings[0].CorrectionGroupKey)
		u.Findings[0].CorrectionGroupKey = nil
		u.Hash = db.FrictionHash(u.Findings, u.RulesVersion)
		require.NoError(t, local.UpdateSessionSignals(ctx, id, db.SessionSignalUpdate{Friction: &u}))
	}
	_, err = pusher.Push(ctx, false, nil)
	require.NoError(t, err)
	// Model a replica that already has error groups but predates corrections.
	_, err = pusher.pg.ExecContext(ctx, `ALTER TABLE friction_findings DROP COLUMN correction_group_key`)
	require.NoError(t, err)
	assert.False(t, pushSchemaCurrent(ctx, pusher.pg))
	store, err := NewStore(ctx, pgURL, "agentsview", true)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	_, err = store.FrictionErrorGroups(ctx, "correction", "", 100)
	require.ErrorIs(t, err, db.ErrFrictionGroupsUnavailable)
	errorsBefore, err := store.FrictionErrorGroups(ctx, "error", "", 100)
	require.NoError(t, err)
	require.Len(t, errorsBefore, 1)
	assert.Equal(t, 2, errorsBefore[0].OccurrenceCount)
	require.NoError(t, EnsureSchema(ctx, pusher.pg, "agentsview"))
	pending, err := store.FrictionErrorGroups(ctx, "correction", "", 100)
	require.NoError(t, err)
	assert.Empty(t, pending)
	for _, id := range ids {
		u := computePushFriction(t, local, id)
		require.NoError(t, local.UpdateSessionSignals(ctx, id, db.SessionSignalUpdate{Friction: &u}))
	}
	next, err := pusher.Push(ctx, false, nil)
	require.NoError(t, err)
	require.Equal(t, 2, next.SessionsPushed)
	got, err := store.FrictionErrorGroups(ctx, "correction", "", 100)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, 2, got[0].OccurrenceCount)
	assert.Equal(t, 2, got[0].SessionCount)
	assert.Equal(t, "reply-b", got[0].SessionID)
	assert.Equal(t, 2, got[0].MessageOrdinal)
	assert.Nil(t, got[0].CallIndex)
	assert.Equal(t, "no, use pnpm not npm", got[0].ToolName)
	want, err := local.FrictionErrorGroups(ctx, "correction", "", 100)
	require.NoError(t, err)
	assert.Equal(t, want, got)
	errorsAfter, err := store.FrictionErrorGroups(ctx, "error", "", 100)
	require.NoError(t, err)
	assert.Equal(t, errorsBefore, errorsAfter)
}

func TestHostedRawFrictionWritesWithoutGroupColumns(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newProjectionFixture(t)
	_, err := f.admin.ExecContext(ctx, `ALTER TABLE friction_findings DROP COLUMN correction_group_key, DROP COLUMN error_group_key`)
	require.NoError(t, err)
	outcome := projectionOutcome("install the dependencies")
	result := &outcome.Outcome.Results[0].Result
	result.Messages = append(result.Messages,
		parser.ParsedMessage{Ordinal: 2, Role: parser.RoleAssistant, Content: "Running npm."},
		parser.ParsedMessage{Ordinal: 3, Role: parser.RoleUser, Content: "No, use pnpm not npm."},
		parser.ParsedMessage{Ordinal: 4, Role: parser.RoleAssistant, Content: "Understood."})
	m, _ := f.accept(t, "device-a", "capture-a", "")
	require.NoError(t, f.sink.Project(ctx, f.lease(t, m), m, outcome))
	resolved, err := f.sink.Resolve(ctx, "codex:portable")
	require.NoError(t, err)
	got := pgFrictionFindings(t, &Sync{pg: f.runtime}, resolved.SessionID)
	require.Len(t, got, 1)
	assert.Equal(t, "correction", got[0].Kind)
	assert.Equal(t, "No, use pnpm not npm.", got[0].Text)
}
