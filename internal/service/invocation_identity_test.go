package service_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/service"
)

type identityStore struct {
	db.Store
	id  string
	err error
}

func (s identityStore) GetArchiveID(context.Context) (string, error) { return s.id, s.err }

func TestInvocationIdentity(t *testing.T) {
	for _, tc := range []struct {
		name, id string
		err      error
	}{
		{name: "archive", id: "stable-archive"},
		{name: "missing", err: db.ErrArchiveIDMissing},
		{name: "empty"},
		{name: "failure", err: errors.New("store failure")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := service.NewReadOnlyBackend(identityStore{id: tc.id, err: tc.err})
			pair, err := backend.InvocationIdentity(t.Context())
			if tc.err != nil {
				require.ErrorIs(t, err, tc.err)
				assert.Nil(t, pair)
				return
			}
			if tc.id == "" {
				require.ErrorIs(t, err, db.ErrArchiveIDMissing)
				assert.Nil(t, pair)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "anonymous", pair.Principal)
			assert.Equal(t, tc.id, pair.ArchiveID)
			pair, err = backend.InvocationIdentity(service.WithPrincipal(t.Context(), "bearer:fixture"))
			require.NoError(t, err)
			assert.Equal(t, "bearer:fixture", pair.Principal)
		})
	}
}
