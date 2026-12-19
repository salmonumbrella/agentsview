package main

import (
	"context"
	"time"

	"go.kenn.io/agentsview/internal/dream"
	"go.kenn.io/agentsview/internal/poller"
)

func dreamJob(
	store dream.Store, opts dream.Options, tracker workTracker,
	pending func(context.Context) bool,
) poller.Job {
	return poller.Job{
		Name: "dream", Interval: time.Hour, RunAtStart: true,
		Run: func(ctx context.Context) error {
			if tracker != nil {
				done, ok := tracker.BeginWork()
				if !ok {
					return nil
				}
				defer done()
			}
			// A digest is immutable. Wait for startup ingestion so an
			// incomplete archive does not freeze a partial day's evidence.
			if pending(ctx) {
				return nil
			}
			return dream.CatchUp(ctx, store, opts)
		},
	}
}

// startReviewPoller wakes a dream-capable job once startup has settled. The
// daemon can exit before its first hourly tick. The waiter holds no work lease;
// reconciliation and the normal idle lifecycle remain independently owned.
func startReviewPoller(ctx context.Context, job poller.Job, startupPending func(context.Context) bool) func() {
	pendingAtStart := startupPending != nil && startupPending(ctx)
	scheduler := poller.Start(ctx, job)
	if !pendingAtStart {
		return scheduler.Wait
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(time.Second)
		defer tick.Stop()
		for startupPending(ctx) {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
		// The scheduler serializes this with the regular job. A combined
		// review wakes friction first so dream can use its current evidence.
		_ = scheduler.TriggerNow(job.Name)
	}()
	return func() {
		scheduler.Wait()
		<-done
	}
}
