//go:build !windows

package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestReplicaWatchLifecyclePublishesAndDeliversWake(t *testing.T) {
	dir := t.TempDir()
	wake, cleanup, err := installReplicaWatchLifecycle(
		dir, "pg", "team", nil,
	)
	require.NoError(t, err)
	t.Cleanup(cleanup)

	require.ErrorContains(t, notifyReplicaWatchLifecycle(t.Context(), dir, "pg", "other"), "not running")
	require.NoError(t, notifyReplicaWatchLifecycle(
		t.Context(), dir, "pg", "team",
	))
	select {
	case <-wake:
	case <-time.After(time.Second):
		require.FailNow(t, "replica watch owner did not receive lifecycle wake")
	}
}

func TestReplicaWatchLifecycleMatchesAllTargetNames(t *testing.T) {
	dir := t.TempDir()
	wake, cleanup, err := installReplicaWatchLifecycle(dir, "pg", "team", []string{"team", "line\nbreak"})
	require.NoError(t, err)
	t.Cleanup(cleanup)
	require.ErrorContains(t, notifyReplicaWatchLifecycle(t.Context(), dir, "pg", "line"), "not running")
	require.NoError(t, notifyReplicaWatchLifecycle(t.Context(), dir, "pg", "line\nbreak"))
	select {
	case <-wake:
	case <-time.After(time.Second):
		require.FailNow(t, "watcher missed the non-default target wake")
	}
}
