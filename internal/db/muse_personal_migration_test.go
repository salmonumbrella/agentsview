//go:build fts5

package db

import (
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
)

// The archive holds no transcripts, so only an open-time update can name these.
func TestOpenRestoresMusePersonalProject(t *testing.T) {
	ctx := t.Context()
	d := testDB(t)
	path := d.Path()
	muse := func(s *Session) { s.Agent = "muse-personal" }
	insertSession(t, d, "blank", "", muse)
	insertSession(t, d, "assigned", "", muse)
	insertSession(t, d, "follower", "", muse, func(s *Session) {
		s.ParentSessionID, s.RelationshipType = Ptr("assigned"), "subagent"
	})
	insertSession(t, d, "other", "", func(s *Session) { s.Agent = "claude" })
	_, err := d.AssignSessionProject(ctx, "assigned", "chosen_project")
	require.NoError(t, err)
	const before = "2000-01-01T00:00:00.000Z"
	require.NoError(t, d.Update(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `UPDATE sessions SET local_modified_at = ?`, before); err != nil {
			return err
		}
		return writeUserVersion(ctx, tx, 282)
	}))
	require.NoError(t, d.Close())
	next, err := OpenDaemonWithProgress(ctx, path, config.ArchiveContentFull, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, next.Close()) })
	d = next

	session := func(id string) *Session {
		s, err := d.GetSessionFull(ctx, id)
		require.NoError(t, err)
		require.NotNil(t, s)
		return s
	}
	blank := session("blank")
	assert.Equal(t, "muse_personal", blank.Project)
	require.NotNil(t, blank.LocalModifiedAt)
	assert.NotEqual(t, before, *blank.LocalModifiedAt)
	assert.Equal(t, "chosen_project", session("assigned").Project)
	assert.Equal(t, "chosen_project", session("follower").Project)
	assert.Empty(t, session("other").Project)

	snapshots, err := d.ListSessionProjectIdentitySnapshotsByID(ctx, []string{"blank", "other"})
	require.NoError(t, err)
	assert.Equal(t, "muse_personal", snapshots["blank"].Project)
	assert.Empty(t, snapshots["other"].Project)
	observations, err := d.ListProjectIdentityObservations(ctx, []string{"muse_personal"})
	require.NoError(t, err)
	assert.Len(t, observations, 1)

	_, err = d.ClearSessionProjectAssignment(ctx, "assigned")
	require.NoError(t, err)
	assert.Equal(t, "muse_personal", session("assigned").Project)
	assert.Equal(t, "muse_personal", session("follower").Project)
}
