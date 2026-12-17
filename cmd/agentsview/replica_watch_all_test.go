package main

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/clickhouse"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/storage"
	syncpkg "go.kenn.io/agentsview/internal/sync"
)

const watchAllConfig = `
default_pg = "team"
default_clickhouse = "team"

[pg.team]
url = "postgres://127.0.0.1/team"
projects = ["api"]
[pg.personal]
url = "postgres://127.0.0.1/personal"
exclude_projects = ["api"]

[clickhouse.team]
url = "clickhouse://127.0.0.1:9000/team"
projects = ["api"]
[clickhouse.personal]
url = "clickhouse://127.0.0.1:9000/personal"
exclude_projects = ["api"]
`

func watchAllFixture(t *testing.T, backend storage.Replica) (config.Config, []watchTarget) {
	t.Helper()
	isolateDeploymentEnv(t)
	dir := testDataDir(t)
	clearConfiguredAgentEnvVars(t)
	isolateDefaultAgentDirs(t, dir)
	restoreTestLogOutput(t)
	writeTestConfig(t, dir, watchAllConfig)
	cfg, err := config.LoadMinimalFor(replicaConfigScope(backend, nil))
	require.NoError(t, err)
	targets, err := resolveWatchTargets(backend, cfg, ReplicaPushConfig{AllTargets: true}, "")
	require.NoError(t, err)
	require.Len(t, targets, 2)
	return cfg, targets
}

// Require a daemon in an empty runtime directory so the real command reaches
// writer selection without starting a daemon or connecting to either replica.
func TestReplicaWatchAllCommand(t *testing.T) {
	for _, backend := range []storage.Replica{pgReplica{}, clickhouse.Backend{}} {
		t.Run(backend.Name(), func(t *testing.T) {
			cfg, targets := watchAllFixture(t, backend)
			cmd := newReplicaPushCommand(backend)
			cmd.SetArgs([]string{"--watch", "--all", "--no-start-daemon"})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			err := cmd.ExecuteContext(ctx)
			require.ErrorIs(t, err, errNoWritableDaemon)
			assert.ErrorContains(t, err, backend.Name()+" push --watch:")
			for _, target := range targets {
				rec, err := loadTargetWatchRecord(cfg.DataDir, backend.Name(), target.target)
				require.NoError(t, err)
				assert.Contains(t, rec.LastError, errNoWritableDaemon.Error())
				assert.False(t, rec.FailingSince.IsZero())
			}
		})
	}
}

func TestReplicaWatchAllRejectsHostedDestination(t *testing.T) {
	cfg, _ := watchAllFixture(t, pgReplica{})
	other := cfg.PGTargets["personal"]
	other.RawTenant = "tenant"
	cfg.PGTargets["personal"] = other
	_, err := resolveWatchTargets(pgReplica{}, cfg, ReplicaPushConfig{AllTargets: true}, "")
	require.ErrorContains(t, err, "target personal: pg push cannot mutate a hosted-owned projection")
}

type watchAllReplica struct {
	pgReplica
	connect func(storage.ReplicaTarget, storage.PusherOptions) (storage.Pusher, error)
}

func (r watchAllReplica) NewPusher(
	_ context.Context, target storage.ReplicaTarget, _ *db.DB, opts storage.PusherOptions,
) (storage.Pusher, error) {
	return r.connect(target, opts)
}

func TestReplicaWatchAllLocalRebuildAndRetry(t *testing.T) {
	_, targets := watchAllFixture(t, pgReplica{})
	local := testLocalArchiveWriteBackend(t)
	local.ensurePricing = func(context.Context, *db.DB) error { return nil }
	synctest.Test(t, func(t *testing.T) {
		hooks := newPushWatchOwnerHarness().hooks()
		hooks.newLoop = nil
		hooks.newReplicaPusher = nil
		var syncs int
		hooks.startupSync = func(context.Context, *syncpkg.Engine, bool) (bool, error) {
			syncs++
			return true, nil
		}
		local.watchHooks = hooks
		team, personal := &fakeTarget{}, &fakeTarget{}
		var order []string
		replica := watchAllReplica{connect: func(target storage.ReplicaTarget, opts storage.PusherOptions) (storage.Pusher, error) {
			order = append(order, opts.SyncStateTarget)
			if opts.SyncStateTarget == "team" {
				assert.Equal(t, "postgres://127.0.0.1/team", target.URL)
				assert.Equal(t, []string{"api"}, opts.Projects)
				assert.Empty(t, opts.ExcludeProjects)
				assert.True(t, opts.MigrateLegacySyncState)
				if len(order) == 1 {
					return nil, errors.New("offline")
				}
				return team, nil
			}
			assert.Equal(t, "postgres://127.0.0.1/personal", target.URL)
			assert.Empty(t, opts.Projects)
			assert.Equal(t, []string{"api"}, opts.ExcludeProjects)
			assert.False(t, opts.MigrateLegacySyncState)
			return personal, nil
		}}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- local.ReplicaPushWatch(ctx, replica, targets, ReplicaPushConfig{AllTargets: true}, time.Minute, time.Hour)
		}()
		synctest.Wait()
		assert.Equal(t, []string{"team", "personal"}, order)
		assert.Equal(t, 1, syncs)
		require.Len(t, personal.pushOpts, 1)
		assert.True(t, personal.pushOpts[0].Full)
		time.Sleep(time.Minute)
		synctest.Wait()
		assert.Equal(t, []string{"team", "personal", "team"}, order)
		require.Len(t, team.pushOpts, 1)
		assert.True(t, team.pushOpts[0].Full)
		assert.Len(t, personal.pushOpts, 1)
		cancel()
		require.NoError(t, <-done)
		require.Len(t, team.pushOpts, 2)
		require.Len(t, personal.pushOpts, 2)
		assert.False(t, team.pushOpts[1].Full)
		assert.False(t, personal.pushOpts[1].Full)
		assert.Equal(t, 1, team.closed)
		assert.Equal(t, 1, personal.closed)
	})
}

func TestReplicaWatchAllDaemonIndependentRetries(t *testing.T) {
	cfg, targets := watchAllFixture(t, clickhouse.Backend{})
	synctest.Test(t, func(t *testing.T) {
		for i, target := range targets {
			targets[i].health = newReplicaWatchHealth(cfg.DataDir, "clickhouse", target.target, time.Hour, time.Now)
		}
		var notify func()
		attempts := map[string][]ReplicaPushConfig{}
		wake := make(chan struct{}, 1)
		hooks := &archivePushWatchHooks{
			startArchiveNotifications: func(_ context.Context, changed func()) (func(), func()) {
				notify = changed
				return func() {}, func() {}
			},
			replicaPush: func(
				_ context.Context, target watchTarget, _ pushReason, cfg ReplicaPushConfig,
			) (storage.PushResult, error) {
				name := target.target.Name
				attempts[name] = append(attempts[name], cfg)
				generation := int64(7)
				if name == "team" {
					if len(attempts[name]) <= 2 {
						return storage.PushResult{}, storage.PushNotStartedError{Err: errors.New("team offline")}
					}
					generation = 14
				}
				return storage.PushResult{Vectors: storage.VectorPushResult{GenerationID: generation}}, nil
			},
		}
		backend := daemonArchiveWriteBackend{watchHooks: hooks}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- backend.ReplicaPushWatch(
				ctx, clickhouse.Backend{}, targets,
				ReplicaPushConfig{AllTargets: true, Full: true, LifecycleWake: wake}, time.Minute, time.Hour,
			)
		}()
		advance := func(d time.Duration) {
			t.Helper()
			synctest.Wait()
			time.Sleep(d)
			synctest.Wait()
		}
		advance(time.Minute)
		require.Len(t, attempts["team"], 2)
		require.Len(t, attempts["personal"], 1)
		failed, err := loadTargetWatchRecord(cfg.DataDir, "clickhouse", targets[0].target)
		require.NoError(t, err)
		assert.Contains(t, failed.LastError, "team offline")
		healthy, err := loadTargetWatchRecord(cfg.DataDir, "clickhouse", targets[1].target)
		require.NoError(t, err)
		assert.Empty(t, healthy.LastError)
		assert.False(t, healthy.LastSuccessAt.IsZero())

		notify()
		advance(time.Minute)
		assert.Len(t, attempts["team"], 2, "a new change must respect the longer retry")
		require.Len(t, attempts["personal"], 2)
		assert.True(t, attempts["personal"][1].NoSourceSync)
		assert.False(t, attempts["personal"][1].Full)
		assert.Equal(t, int64(7), attempts["personal"][1].LastReconciledVectorGeneration)
		advance(time.Minute)
		require.Len(t, attempts["team"], 3)
		assert.True(t, attempts["team"][2].Full)
		assert.False(t, attempts["team"][2].NoSourceSync)
		rec, err := loadTargetWatchRecord(cfg.DataDir, "clickhouse", targets[0].target)
		require.NoError(t, err)
		assert.Empty(t, rec.LastError)
		assert.False(t, rec.LastSuccessAt.IsZero())
		wake <- struct{}{}
		advance(time.Minute)
		require.Len(t, attempts["team"], 4)
		require.Len(t, attempts["personal"], 3)
		assert.Equal(t, int64(14), attempts["team"][3].LastReconciledVectorGeneration)
		assert.False(t, attempts["team"][3].NoSourceSync)
		assert.False(t, attempts["personal"][2].NoSourceSync)
		advance(time.Hour)
		assert.Len(t, attempts["team"], 5, "the recovered target gets a floor push")
		assert.Len(t, attempts["personal"], 4, "the healthy target keeps its floor")
		cancel()
		require.NoError(t, <-done)
	})
}

func TestReplicaWatchAllSerializesAndBoundsStalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var active atomic.Int32
		var visits []string
		var notify func()
		watch := archivePushWatch{
			debounce: time.Minute, interval: 2 * time.Hour,
			startNotifications: func(_ context.Context, changed func()) (func(), func()) {
				notify = changed
				return func() {}, func() {}
			},
		}
		for _, name := range []string{"slow", "fast"} {
			target := &pushTarget{label: name}
			target.push = func(ctx context.Context, reason pushReason, _ bool, progress func(storage.PushProgress)) error {
				assert.Equal(t, int32(1), active.Add(1))
				defer active.Add(-1)
				visits = append(visits, name+" "+string(reason))
				switch {
				case reason == reasonShutdown:
					<-ctx.Done()
					return ctx.Err()
				case name == "slow" && len(visits) == 1:
					for i := 1; i <= 3; i++ {
						time.Sleep(10 * time.Minute)
						assert.NoError(t, ctx.Err())
						progress(storage.PushProgress{SessionsDone: i})
					}
					<-ctx.Done()
					return ctx.Err()
				}
				time.Sleep(time.Second)
				return nil
			}
			watch.targets = append(watch.targets, target)
		}
		done := make(chan error, 1)
		go func() { done <- watch.run(ctx) }()
		time.Sleep(45*time.Minute + 2*time.Second)
		synctest.Wait()
		require.Equal(t, []string{"slow startup", "fast startup"}, visits)
		notify()
		synctest.Wait()
		time.Sleep(time.Minute + 3*time.Second)
		synctest.Wait()
		assert.ElementsMatch(t, []string{"slow startup", "fast archive_change"}, visits[2:])
		start := time.Now()
		cancel()
		require.NoError(t, <-done)
		assert.Equal(t, 30*time.Second, time.Since(start))
	})
}

func TestReplicaWatchAllStatusIncludesOfflineHistory(t *testing.T) {
	cfg, targets := watchAllFixture(t, pgReplica{})
	for i, target := range targets {
		h := newReplicaWatchHealth(cfg.DataDir, "pg", target.target, time.Hour, time.Now)
		if i == 0 {
			h.finish(errors.New("team unavailable"))
		} else {
			h.finish(nil)
		}
	}
	calls := 0
	backend := statusStubReplica{status: func(context.Context) error {
		calls++
		if calls == 1 {
			return errors.New("query failed")
		}
		return nil
	}}
	var err error
	out := captureStdout(t, func() {
		err = runReplicaStatus(t.Context(), backend, "", ReplicaStatusConfig{AllTargets: true})
	})
	require.ErrorContains(t, err, "query failed")
	team, personal, ok := strings.Cut(out, "Target: personal")
	require.True(t, ok)
	assert.Contains(t, team, "Target: team (default)")
	assert.Contains(t, team, "team unavailable")
	assert.NotContains(t, team, "PG sessions:")
	assert.Contains(t, personal, "PG sessions:")
	assert.Contains(t, personal, "Watcher last success:")
	assert.NotContains(t, personal, "team unavailable")
}

func TestReplicaWatchStallDeadlineExcludesDaemonSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		target := &pushTarget{push: func(ctx context.Context, _ pushReason, _ bool, progress func(storage.PushProgress)) error {
			time.Sleep(10 * time.Minute)
			progress(storage.PushProgress{Phase: storage.PushPhaseWaitingForSync})
			time.Sleep(30 * time.Minute)
			require.NoError(t, ctx.Err())
			progress(storage.PushProgress{Phase: "preparing"})
			<-ctx.Done()
			return ctx.Err()
		}}
		start := time.Now()
		err := target.attempt(t.Context(), reasonStartup, false, true)
		assert.ErrorContains(t, err, "no push progress")
		assert.Equal(t, 55*time.Minute, time.Since(start))
	})
}

func TestReplicaWatchAllStatusBoundsEachQuery(t *testing.T) {
	watchAllFixture(t, pgReplica{})
	calls := 0
	backend := statusStubReplica{status: func(ctx context.Context) error {
		calls++
		_, bounded := ctx.Deadline()
		assert.True(t, bounded)
		if calls == 1 {
			return context.DeadlineExceeded
		}
		return nil
	}}
	var err error
	out := captureStdout(t, func() {
		err = runReplicaStatus(t.Context(), backend, "", ReplicaStatusConfig{AllTargets: true})
	})
	require.Error(t, err)
	assert.Equal(t, 2, calls)
	assert.Contains(t, out, "Target: personal")
	assert.Contains(t, out, "PG sessions:")
}
