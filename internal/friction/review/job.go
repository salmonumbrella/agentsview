package review

import (
	"context"
	"errors"
	"time"

	"go.kenn.io/agentsview/internal/poller"
)

// JobName is the poller job that keeps digests caught up (spec §8.1).
const JobName = "friction-review"

// Job runs CatchUp hourly, then any work installed with SetAfterCatchUp.
// exclusive serializes each day with sync and resync on SQLite
// (engine.RunExclusive) or with manual runs on pg serve; nil runs the work
// directly. The after-catch-up work runs outside exclusive.
func Job(r *Runner, exclusive func(func() error) error) poller.Job {
	return JobWithSuccessfulCatchUp(r, exclusive, nil)
}

// JobWithSuccessfulCatchUp runs dependent work outside the archive barrier
// once the friction catch-up completes without a failed or deferred day.
func JobWithSuccessfulCatchUp(
	r *Runner, exclusive func(func() error) error, afterSuccess func(context.Context),
) poller.Job {
	return poller.Job{
		Name:       JobName,
		Interval:   time.Hour,
		Jitter:     5 * time.Minute,
		Cooldown:   10 * time.Minute,
		RunAtStart: true,
		Run: func(ctx context.Context) error {
			deferred := false
			catchUpErr := r.catchUp(ctx, exclusive, nil, nil, func() { deferred = true })
			afterErr := r.runAfterCatchUp(ctx)
			if catchUpErr == nil && !deferred && afterSuccess != nil && ctx.Err() == nil {
				afterSuccess(ctx)
			}
			return errors.Join(catchUpErr, afterErr)
		},
	}
}
