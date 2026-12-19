//go:build chtest

package clickhouse

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/clickhouse/chtest"
)

func TestInvocationArchiveID(t *testing.T) {
	t.Parallel()
	var previous string
	for range 2 {
		dsn, name := chtest.FreshDatabase(t)
		firstStore := NewStoreFromDB(chtest.Open(t, dsn, name), nil)
		first, err := firstStore.GetArchiveID(t.Context())
		require.NoError(t, err)
		require.NotEmpty(t, first)
		reopened := NewStoreFromDB(chtest.Open(t, dsn, name), nil)
		second, err := reopened.GetArchiveID(t.Context())
		require.NoError(t, err)
		assert.Equal(t, first, second)
		assert.NotEqual(t, previous, first)
		previous = first
	}
}
