//go:build chtest

package clickhouse

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/clickhouse/chtest"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/server"
	"go.kenn.io/agentsview/internal/storage"
)

func TestClickHousePeerLinks(t *testing.T) {
	t.Parallel()
	near := dbtest.OpenTestDB(t)
	far, err := db.Open(t.Context(), filepath.Join(t.TempDir(), "far.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, far.Close()) })
	dbtest.SeedPeerLinks(t, near, far)
	dsn, database := chtest.FreshDatabase(t)
	target := Target{URL: dsn, Database: database}
	for _, local := range []*db.DB{near, far} {
		_, err := newTestSync(t, local, target, storage.PusherOptions{}).Push(t.Context(), false, nil)
		require.NoError(t, err)
	}
	store, err := NewStore(t.Context(), target)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })

	cfg := config.Config{Host: "127.0.0.1", DataDir: t.TempDir()}
	dbtest.AssertPeerLinks(t, server.New(cfg, store, nil).Handler())
}
