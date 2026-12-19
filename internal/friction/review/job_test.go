package review_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/friction"
	"go.kenn.io/agentsview/internal/friction/review"
)

func TestJob(t *testing.T) {
	t.Run("exclusive", func(t *testing.T) {
		d := dbtest.OpenTestDB(t)
		seed(t, d, subject{id: "s", ended: "2026-09-21T10:00:00Z"})
		r := newRunner(d)
		r.BackfillDays = 1
		calls := 0
		job := review.Job(r, func(work func() error) error { calls++; return work() })
		require.NoError(t, job.Run(t.Context()))
		assert.Equal(t, 1, calls, "one date is built under the exclusive section")
		got, err := d.GetFrictionDigest(t.Context(), "2026-09-21")
		require.NoError(t, err)
		assert.NotNil(t, got)
	})

	t.Run("direct", func(t *testing.T) {
		d := dbtest.OpenTestDB(t)
		seed(t, d, subject{id: "s", ended: "2026-09-21T10:00:00Z"})
		direct := review.Job(newRunner(d), nil)
		require.NoError(t, direct.Run(t.Context()), "nil exclusive runs the work directly")
		got, err := d.GetFrictionDigest(t.Context(), "2026-09-21")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, 1, got.SessionsScanned)
	})
}

func TestJobYieldsBetweenDates(t *testing.T) {
	d := dbtest.OpenTestDB(t)
	seed(t, d, subject{id: "first", ended: "2026-09-20T10:00:00Z"})
	released := false
	r := newRunner(d)
	r.BackfillDays = 2
	job := review.Job(r, func(work func() error) error {
		err := work()
		if !released {
			released = true
			require.NotNil(t, stored(t, d, "2026-09-20"))
			assert.Nil(t, stored(t, d, "2026-09-21"), "the first day releases the barrier before the second is built")
			// A sync between dates supplies a session that the next build must see.
			seed(t, d, subject{id: "arrived", ended: "2026-09-21T10:00:00Z"})
		}
		return err
	})
	require.NoError(t, job.Run(t.Context()))
	got := stored(t, d, "2026-09-21")
	require.NotNil(t, got)
	assert.Equal(t, 1, got.SessionsScanned)
}

func TestJobRunsAfterCatchUpWork(t *testing.T) {
	d := dbtest.OpenTestDB(t)
	seed(t, d, subject{id: "s", ended: "2026-09-21T10:00:00Z"})
	r := newRunner(d)
	r.BackfillDays = 1
	inExclusive := false
	job := review.Job(r, func(work func() error) error {
		inExclusive = true
		defer func() { inExclusive = false }()
		return work()
	})
	var sawDigest, sawExclusive bool
	r.SetAfterCatchUp(func(ctx context.Context) error {
		sawDigest = stored(t, d, "2026-09-21") != nil
		sawExclusive = inExclusive
		return errors.New("kata went away")
	})
	err := job.Run(t.Context())
	require.EqualError(t, err, "kata went away", "the job reports the work's failure")
	assert.True(t, sawDigest, "the work runs after the day's digest is stored")
	assert.False(t, sawExclusive, "the work runs outside the exclusive section")
}

func TestDreamJobWaitsForSuccessfulFrictionCatchUp(t *testing.T) {
	d := dbtest.OpenTestDB(t)
	seed(t, d, subject{id: "s", ended: "2026-09-21T10:00:00Z"})
	r := newRunner(d)
	r.BackfillDays = 1
	barrierErr := errors.New("archive temporarily unavailable")
	autoFileErr := errors.New("kata unavailable")
	r.SetAfterCatchUp(func(context.Context) error { return autoFileErr })

	failed := true
	calls := 0
	job := review.JobWithSuccessfulCatchUp(r, func(work func() error) error {
		if failed {
			return barrierErr
		}
		return work()
	}, func(context.Context) {
		calls++
		require.NotNil(t, stored(t, d, "2026-09-21"))
	})

	require.ErrorIs(t, job.Run(t.Context()), barrierErr)
	require.Zero(t, calls)
	failed = false
	require.ErrorIs(t, job.Run(t.Context()), autoFileErr)
	require.Equal(t, 1, calls)
}

func TestDreamJobWaitsForDeferredFrictionDates(t *testing.T) {
	d := dbtest.OpenTestDB(t)
	seed(t, d,
		subject{id: "pending", ended: "2026-09-20T10:00:00Z", rules: "friction-v0"},
		subject{id: "ready", ended: "2026-09-21T10:00:00Z"},
	)
	r := newRunner(d)
	r.BackfillDays = 2
	calls := 0
	job := review.JobWithSuccessfulCatchUp(r, nil, func(context.Context) { calls++ })

	require.NoError(t, job.Run(t.Context()), "deferred evidence is not a Friction Log failure")
	require.Nil(t, stored(t, d, "2026-09-20"))
	require.NotNil(t, stored(t, d, "2026-09-21"), "Friction Log still builds complete dates")
	require.Zero(t, calls, "dream must wait for the deferred evidence")

	require.NoError(t, d.UpdateSessionSignals(t.Context(), "pending", db.SessionSignalUpdate{
		Friction: &db.SessionFrictionUpdate{RulesVersion: friction.RulesVersion, Hash: "fixture"},
	}))
	require.NoError(t, job.Run(t.Context()))
	require.NotNil(t, stored(t, d, "2026-09-20"))
	require.Equal(t, 1, calls)
}
