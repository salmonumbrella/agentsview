package main

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/dream"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/server"
	"go.kenn.io/agentsview/internal/sync"
)

func TestDreamJobWaitsForStartupThenBuildsYesterday(t *testing.T) {
	d := dbtest.OpenTestDB(t)
	opts := dream.Options{
		Enabled: true, Machine: "machine-a", Location: time.UTC,
		Now: func() time.Time { return time.Date(2026, 1, 3, 3, 0, 0, 0, time.UTC) },
	}
	engine := sync.NewEngine(t.Context(), d, sync.EngineConfig{ProviderFactories: []parser.ProviderFactory{}})
	t.Cleanup(engine.Close)
	local := server.New(config.Config{DataDir: t.TempDir()}, d, engine)
	noSync := server.New(config.Config{NoSync: true, DataDir: t.TempDir()}, d, engine)
	require.False(t, noSync.DreamArchivePending(t.Context()), "allow the archive as-is after --no-sync startup")
	job := dreamJob(d, opts, nil, local.DreamArchivePending)
	require.True(t, job.RunAtStart)
	require.Equal(t, time.Hour, job.Interval)
	run := job.Run
	attempts := make(chan error, 2)
	job.Run = func(ctx context.Context) error {
		err := run(ctx)
		attempts <- err
		return err
	}
	ctx, cancel := context.WithCancel(t.Context())
	wait := startReviewPoller(ctx, job, local.DreamArchivePending)
	t.Cleanup(func() {
		cancel()
		wait()
	})

	requireDreamAttempt(t, attempts)
	_, err := d.DreamDigest(t.Context(), "machine-a", "2026-01-02")
	require.ErrorIs(t, err, sql.ErrNoRows)

	engine.RecordStartupReconciled(sync.SyncStats{}, nil)
	requireDreamAttempt(t, attempts)
	digest, err := d.DreamDigest(t.Context(), "machine-a", "")
	require.NoError(t, err)
	require.Equal(t, "2026-01-02", digest.Date)
	require.Empty(t, digest.Findings)
}

func requireDreamAttempt(t *testing.T, attempts <-chan error) {
	t.Helper()
	select {
	case err := <-attempts:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for the review scheduler")
	}
}

func TestDreamJobFollowsFrictionAttempt(t *testing.T) {
	var passes []string
	frictionErr := errors.New("friction review failed")
	run := runDreamAfterFriction(func(ctx context.Context) error {
		passes = append(passes, "friction")
		return frictionErr
	}, func(ctx context.Context) error {
		passes = append(passes, "dream")
		return errors.New("dream request failed")
	})
	require.Equal(t, frictionErr, run(t.Context()), "dream errors do not affect the friction schedule")
	require.Equal(t, []string{"friction", "dream"}, passes)
}
