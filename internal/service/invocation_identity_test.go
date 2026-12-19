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

func TestInvocationModelDirectBinding(t *testing.T) {
	backend := service.NewReadOnlyBackend(dbtest.OpenTestDB(t))
	ctx := service.WithPrincipal(t.Context(), "bearer:fixture")
	pair, err := backend.InvocationIdentity(ctx)
	require.NoError(t, err)
	req := service.InvocationModelRequest{Agent: "codex", SessionID: "example", At: "2026-01-01T10:00:01Z", ExpectedIdentity: pair}
	result, err := backend.InvocationModel(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, "session_not_found", result.Reason)
	result, err = backend.InvocationModel(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, &service.InvocationModelResult{State: "unavailable", Reason: "archive_mismatch"}, result)
	req.ExpectedIdentity = &service.InvocationIdentity{ArchiveID: "other", Principal: pair.Principal}
	result, err = backend.InvocationModel(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, &service.InvocationModelResult{State: "unavailable", Reason: "archive_mismatch"}, result)
	req.ExpectedIdentity = &service.InvocationIdentity{ArchiveID: pair.ArchiveID}
	_, err = backend.InvocationModel(ctx, req)
	require.ErrorIs(t, err, service.ErrInvalidInvocationModelRequest)
}
