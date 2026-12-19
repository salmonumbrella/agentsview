//go:build chtest

package clickhouse

import (
	"testing"

	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/db"
)

func TestInvocationBindingRequiresCompleteCalls(t *testing.T) {
	_, s, conn := changedOnlyFixture(t)
	store := newTestStore(t, conn, s.target)
	_, err := store.InvocationSourceBinding(t.Context(), fixtureAlphaID)
	require.NoError(t, err)
	_, err = conn.ExecContext(t.Context(), "ALTER TABLE tool_calls DELETE WHERE session_id = ? SETTINGS mutations_sync = 2", fixtureAlphaID)
	require.NoError(t, err)
	_, err = store.InvocationSourceBinding(t.Context(), fixtureAlphaID)
	require.Error(t, err)
	require.True(t, store.SessionSourceChanged(err))
}

func TestInvocationBindingRequiresCurrentFacts(t *testing.T) {
	_, s, conn := changedOnlyFixture(t)
	store := newTestStore(t, conn, s.target)
	_, err := conn.ExecContext(t.Context(), "ALTER TABLE sessions UPDATE dashboard_facts_version = 0 WHERE id = ? SETTINGS mutations_sync = 2", fixtureAlphaID)
	require.NoError(t, err)
	_, err = store.InvocationSourceBinding(t.Context(), fixtureAlphaID)
	require.ErrorIs(t, err, db.ErrSessionRevisionUnavailable)
	_, err = store.SessionSourceBinding(t.Context(), fixtureAlphaID)
	require.NoError(t, err)
}
