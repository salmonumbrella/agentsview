package service_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/service"
)

func TestInvocationIdentity(t *testing.T) {
	store := dbtest.OpenTestDB(t)
	id, err := store.GetArchiveID(t.Context())
	require.NoError(t, err)
	backend := service.NewReadOnlyBackend(store)
	pair, err := backend.InvocationIdentity(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "anonymous", pair.Principal)
	assert.Equal(t, id, pair.ArchiveID)
	pair, err = backend.InvocationIdentity(service.WithPrincipal(t.Context(), "bearer:fixture"))
	require.NoError(t, err)
	assert.Equal(t, "bearer:fixture", pair.Principal)
}
