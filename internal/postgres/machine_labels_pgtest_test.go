//go:build pgtest

package postgres

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/storage"
)

func TestMachineLastPushAtOnlyAfterCompletePush(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	usage := db.UsageEvent{Source: "session", Model: "model", DedupKey: "session:usage", InputTokens: 1}
	f := newUsagePushFixture(t, []db.UsageEvent{usage})
	store := &Store{pg: f.pusher.pg}
	read := func() map[string]string {
		t.Helper()
		got, err := store.GetMachineLastPushAt(ctx)
		require.NoError(t, err)
		return got
	}
	hubNow := func() time.Time {
		t.Helper()
		var now time.Time
		require.NoError(t, f.pusher.pg.QueryRowContext(ctx, "SELECT now()").Scan(&now))
		return now
	}

	first := read()
	require.Contains(t, first, "machine", "initial push included a session")
	before := hubNow()
	result, err := f.pusher.Push(ctx, false, nil)
	require.NoError(t, err)
	require.Zero(t, result.Errors)
	require.Zero(t, result.SessionsPushed)
	after := hubNow()
	idle := read()
	at, err := time.Parse(time.RFC3339Nano, idle["machine"])
	require.NoError(t, err)
	assert.WithinRange(t, at, before, after)
	assert.NotEqual(t, first, idle, "an empty push advances the time")

	filtered, err := New(ctx, testPGURL(t), pgPushTestSchema, f.local, "machine", true,
		storage.PusherOptions{Projects: []string{"project"}})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, filtered.Close()) })
	result, err = filtered.Push(ctx, false, nil)
	require.NoError(t, err)
	require.Zero(t, result.Errors)
	assert.Equal(t, idle, read(), "a filtered push leaves the previous time intact")

	usage.SessionID = f.session.ID
	usage.OccurredAt = "invalid"
	require.NoError(t, f.local.ReplaceSessionUsageEvents(ctx, f.session.ID, []db.UsageEvent{usage}))
	result = f.pushMetadataChange(t, "Renamed session", "second-source")
	require.Equal(t, 1, result.Errors)
	assert.Equal(t, idle, read(), "a session error leaves the previous time intact")
}

func TestMachineLastPushAtLatestPerMachine(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	pg, err := Open(ctx, testPGSchemaURL(t, pgPushTestSchema), pgPushTestSchema, true)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Close()) })
	require.NoError(t, EnsureSchema(ctx, pg, pgPushTestSchema))
	_, err = pg.ExecContext(ctx, `INSERT INTO sync_metadata (key, value) VALUES
		('push_marker:old', 'legacy'),
		('push_marker_last_push_at:a', '{"machine":"laptop","at":"2026-06-01T12:00:00+02:00"}'),
		('push_marker_last_push_at:b:scope:1234', '{"machine":"laptop","at":"2026-06-01T11:00:00.125Z"}'),
		('push_marker_last_push_at:c', '{"machine":"desktop","at":"2026-06-01T08:00:00Z"}')`)
	require.NoError(t, err)
	got, err := (&Store{pg: pg}).GetMachineLastPushAt(ctx)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{
		"laptop": "2026-06-01T11:00:00.125Z", "desktop": "2026-06-01T08:00:00Z",
	}, got)
}

func TestPushMachineMetadataWithoutSessionChanges(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const schema = pgPushTestSchema
	pgURL := testPGSchemaURL(t, schema)
	local := testDB(t)
	require.NoError(t, local.SetSyncState(t.Context(), "machine_label:installation-a", "Laptop"))
	require.NoError(t, local.SetSyncState(t.Context(), "machine_alias:old-owner", "installation-a"))
	syncer, err := New(t.Context(), pgURL, schema, local, "installation-a", true, storage.PusherOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, syncer.Close()) })
	require.NoError(t, syncer.EnsureSchema(ctx))
	_, err = syncer.Push(ctx, false, nil)
	require.NoError(t, err)

	store := &Store{pg: syncer.pg}
	labels, err := store.GetMachineLabels(ctx)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"installation-a": "Laptop"}, labels)
	aliases, err := store.GetMachineAliases(ctx)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"old-owner": "installation-a"}, aliases)

	require.NoError(t, local.SetSyncState(t.Context(), "machine_label:installation-a", "Work laptop"))
	require.NoError(t, local.SetSyncState(t.Context(), "machine_alias:older-owner", "installation-a"))
	result, err := syncer.Push(ctx, false, nil)
	require.NoError(t, err)
	assert.Zero(t, result.SessionsPushed)
	labels, err = store.GetMachineLabels(ctx)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"installation-a": "Work laptop"}, labels)
	aliases, err = store.GetMachineAliases(ctx)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"old-owner": "installation-a", "older-owner": "installation-a"}, aliases)

	other := testDB(t)
	require.NoError(t, other.SetSyncState(t.Context(), "machine_alias:old-owner", "installation-b"))
	require.NoError(t, other.SetSyncState(t.Context(), "machine_label:installation-b", "Desktop"))
	otherSync, err := New(t.Context(), pgURL, schema, other, "installation-b", true, storage.PusherOptions{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, otherSync.Close()) })
	_, err = otherSync.Push(ctx, false, nil)
	require.NoError(t, err)
	aliases, err = store.GetMachineAliases(ctx)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"old-owner": "installation-b", "older-owner": "installation-a"}, aliases)
	labels, err = store.GetMachineLabels(ctx)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"installation-a": "Work laptop", "installation-b": "Desktop"}, labels)
}

func TestMachineLastPushAtUnchangedOnMappingFailure(t *testing.T) {
	for _, withSession := range []bool{false, true} {
		t.Run(map[bool]string{false: "empty", true: "session"}[withSession], func(t *testing.T) {
			t.Parallel()
			syncer, local, pg, ctx := newSessionProvenancePushSync(t, pgPushTestSchema)
			_, err := syncer.Push(ctx, true, nil)
			require.NoError(t, err)
			store := &Store{pg: pg}
			before, err := store.GetMachineLastPushAt(ctx)
			require.NoError(t, err)
			require.Contains(t, before, "workstation", "empty full push records delivery")
			if withSession {
				seedProvenanceSession(t, local, "session-a", "workstation", "sample", "")
			}
			_, err = local.CreateWorktreeProjectMapping(ctx, db.WorktreeProjectMapping{
				Machine: "workstation", PathPrefix: "/work/sample", Layout: db.WorktreeMappingLayoutExplicit,
				Project: "sample", Enabled: true,
			})
			require.NoError(t, err)
			_, err = pg.ExecContext(ctx, `ALTER TABLE source_worktree_project_mappings DROP COLUMN project`)
			require.NoError(t, err)
			_, err = syncer.Push(ctx, false, nil)
			require.Error(t, err)
			after, err := store.GetMachineLastPushAt(ctx)
			require.NoError(t, err)
			assert.Equal(t, before, after)
		})
	}
}
