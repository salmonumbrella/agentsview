//go:build pgtest

package postgres

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
)

func TestInvocationArchiveID(t *testing.T) {
	t.Parallel()
	pg, err := Open(t.Context(), testPGURL(t), schemaTestSchema, true)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, pg.Close()) })
	require.NoError(t, EnsureSchema(t.Context(), pg, schemaTestSchema))
	store := &Store{pg: pg}
	first, err := store.GetArchiveID(t.Context())
	require.NoError(t, err)
	require.NotEmpty(t, first)
	require.NoError(t, EnsureSchema(t.Context(), pg, schemaTestSchema))
	second, err := store.GetArchiveID(t.Context())
	require.NoError(t, err)
	assert.Equal(t, first, second)
	_, err = pg.ExecContext(t.Context(), `DELETE FROM sync_metadata WHERE key='archive_id'`)
	require.NoError(t, err)
	_, err = store.GetArchiveID(t.Context())
	assert.ErrorIs(t, err, db.ErrArchiveIDMissing)
}

func TestHostedInvocationArchiveID(t *testing.T) {
	t.Parallel()
	a := newHostedFixture(t, "identity-a")
	b := newHostedFixture(t, "identity-b")
	var previous string
	for _, f := range []hostedFixture{a, b} {
		store := &HostedStore{physical: &Store{pg: f.runtime}}
		first, err := store.GetArchiveID(t.Context())
		require.NoError(t, err)
		require.NotEmpty(t, first)
		assert.NotEqual(t, previous, first)
		previous = first
		require.NoError(t, EnsureHostedTenant(t.Context(), f.admin, f.schema, f.tenant))
		again, err := store.GetArchiveID(t.Context())
		require.NoError(t, err)
		assert.Equal(t, first, again)
		// Simulate a tenant provisioned before the archive identity row existed.
		_, err = f.admin.ExecContext(t.Context(), `DELETE FROM sync_metadata WHERE key='archive_id'`)
		require.NoError(t, err)
		_, err = store.GetArchiveID(t.Context())
		assert.ErrorIs(t, err, db.ErrArchiveIDMissing)
		require.NoError(t, EnsureHostedTenant(t.Context(), f.admin, f.schema, f.tenant))
		upgraded, err := store.GetArchiveID(t.Context())
		require.NoError(t, err)
		require.NotEmpty(t, upgraded)
		require.NoError(t, EnsureHostedTenant(t.Context(), f.admin, f.schema, f.tenant))
		again, err = store.GetArchiveID(t.Context())
		require.NoError(t, err)
		assert.Equal(t, upgraded, again)
	}
}
