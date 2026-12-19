package db

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSubagentRepairPending(t *testing.T) {
	d := testDB(t)
	pending, err := d.SubagentRepairPending(t.Context())
	require.NoError(t, err)
	require.False(t, pending)
	require.NoError(t, d.SetSyncState(t.Context(), subagentParentRepairQueueStateKey, `["synthetic-child"]`))
	pending, err = d.SubagentRepairPending(t.Context())
	require.NoError(t, err)
	require.True(t, pending)
}
