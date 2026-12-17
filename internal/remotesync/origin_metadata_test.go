package remotesync_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/export"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/remotesync"
	"go.kenn.io/agentsview/internal/server"
	syncpkg "go.kenn.io/agentsview/internal/sync"
	"go.kenn.io/agentsview/internal/testjsonl"
)

func initTestGitRepoWithWorktree(t *testing.T, baseDir, repoName, remoteURL, worktreeName, branch string) (string, string) {
	t.Helper()
	repoDir := filepath.Join(baseDir, repoName)
	wtDir := filepath.Join(baseDir, worktreeName)
	require.NoError(t, os.MkdirAll(repoDir, 0o755))

	runGit := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test User",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test User",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "git %v failed: %s", args, string(out))
	}

	runGit(repoDir, "init", "-b", "main")
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("hello\n"), 0o644))
	runGit(repoDir, "add", "README.md")
	runGit(repoDir, "commit", "-m", "initial")
	if remoteURL != "" {
		runGit(repoDir, "remote", "add", "origin", remoteURL)
	}
	runGit(repoDir, "worktree", "add", "-b", branch, wtDir)
	return repoDir, wtDir
}

func TestRemoteSyncOriginMetadataHTTPWorktreeCatchUpAndUpdates(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	root := t.TempDir()
	sourceDataDir := filepath.Join(root, "source-data")
	collectorDataDir := filepath.Join(root, "collector-data")
	require.NoError(t, os.MkdirAll(sourceDataDir, 0o755))
	require.NoError(t, os.MkdirAll(collectorDataDir, 0o755))

	_, wtDir := initTestGitRepoWithWorktree(
		t, filepath.Join(root, "repos"),
		"widgets", "https://user:secret@example.com/acme/widgets.git",
		"widgets-wt", "feat/sync",
	)

	claudeRoot := filepath.Join(root, "source-claude")
	projDir := filepath.Join(claudeRoot, "-repos-widgets-wt")
	require.NoError(t, os.MkdirAll(projDir, 0o755))

	sess1Path := filepath.Join(projDir, "sess-1.jsonl")
	sess1Body := testjsonl.NewSessionBuilder().
		AddClaudeUser("2026-07-04T10:00:00Z", "first turn in worktree", wtDir).
		AddClaudeAssistant("2026-07-04T10:00:10Z", "done").
		String()
	require.NoError(t, os.WriteFile(sess1Path, []byte(sess1Body), 0o644))

	const (
		sourceInstallID    = "0123456789abcdef0123456789abcdef"
		collectorInstallID = "fedcba9876543210fedcba9876543210"
	)
	sourceDB := dbtest.OpenTestDBAt(t, filepath.Join(sourceDataDir, "sessions.db"))
	_, err := sourceDB.EnsureInstallationIdentity(ctx, sourceInstallID)
	require.NoError(t, err)
	sourceCfg := config.Config{
		Host:           "127.0.0.1",
		Port:           0,
		DataDir:        sourceDataDir,
		DBPath:         filepath.Join(sourceDataDir, "sessions.db"),
		InstallationID: sourceInstallID,
		AuthToken:      "remote-token",
		RequireAuth:    true,
		AgentDirs:      map[parser.AgentType][]string{parser.AgentClaude: {claudeRoot}},
	}
	sourceEngine := syncpkg.NewEngine(ctx, sourceDB, syncpkg.EngineConfig{
		AgentDirs: sourceCfg.AgentDirs,
		Machine:   sourceInstallID,
	})
	sourceStats := sourceEngine.SyncAll(ctx, nil)
	sourceEngine.Close()
	require.Zero(t, sourceStats.Failed)

	// Confirm source captured the linked worktree and sanitized Git remote.
	srcSnaps, err := sourceDB.ListSessionProjectIdentitySnapshotsByID(ctx, []string{"sess-1"})
	require.NoError(t, err)
	require.Contains(t, srcSnaps, "sess-1")
	assert.Equal(t, "widgets", srcSnaps["sess-1"].Project)
	assert.Equal(t, "https://example.com/acme/widgets.git", srcSnaps["sess-1"].GitRemote)
	assert.Equal(t, export.WorktreeLinked, srcSnaps["sess-1"].WorktreeRelationship)

	srv := server.New(sourceCfg, sourceDB, nil)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	collectorDB := dbtest.OpenTestDBAt(t, filepath.Join(collectorDataDir, "sessions.db"))
	_, err = collectorDB.EnsureInstallationIdentity(ctx, collectorInstallID)
	require.NoError(t, err)
	source := remotesync.HTTPSource{URL: ts.URL, Token: "remote-token"}
	runSync := func() remotesync.SyncStats {
		t.Helper()
		prepared, err := (remotesync.RemoteSync{
			Host:    "devbox",
			Source:  source,
			DB:      collectorDB,
			DataDir: collectorDataDir,
		}).Prepare(ctx)
		require.NoError(t, err)
		defer func() { require.NoError(t, prepared.Close()) }()
		stats, err := prepared.ImportActive(ctx)
		require.NoError(t, err)
		return stats
	}

	// Sync 1: imports sess-1 with originating repository identity and project.
	runSync()
	s1, err := collectorDB.GetSession(ctx, "devbox~sess-1")
	require.NoError(t, err)
	assert.Equal(t, "widgets", s1.Project)

	colSnaps, err := collectorDB.ListSessionProjectIdentitySnapshotsByID(ctx, []string{"devbox~sess-1"})
	require.NoError(t, err)
	require.Contains(t, colSnaps, "devbox~sess-1")
	assert.Equal(t, "widgets", colSnaps["devbox~sess-1"].Project)
	assert.Equal(t, "https://example.com/acme/widgets.git", colSnaps["devbox~sess-1"].GitRemote)
	assert.Equal(t, export.WorktreeLinked, colSnaps["devbox~sess-1"].WorktreeRelationship)

	// Reporting export (schema 8) resolves the synced session under the exact
	// same Git repository project key as the source archive.
	dayDate := time.Date(2026, 7, 4, 0, 0, 0, 0, time.UTC)
	now := time.Date(2026, 7, 5, 0, 0, 0, 0, time.UTC)
	srcDay, err := sourceDB.ExportReportingDay(ctx, db.ReportingExportOptions{
		ByMachine:     true,
		Date:          dayDate,
		Now:           now,
		SchemaVersion: export.ReportingTouchSchemaVersion,
	})
	require.NoError(t, err)
	colDay, err := collectorDB.ExportReportingDay(ctx, db.ReportingExportOptions{
		ByMachine:     true,
		Date:          dayDate,
		Now:           now,
		SchemaVersion: export.ReportingTouchSchemaVersion,
	})
	require.NoError(t, err)
	var srcKey, colKey string
	for _, entry := range srcDay.Hours[10].Joint.Projects {
		if entry.Resolution == export.ProjectResolutionResolved && entry.Identity != nil {
			srcKey = entry.Identity.Key
		}
	}
	for _, entry := range colDay.Hours[10].Joint.Projects {
		if entry.Resolution == export.ProjectResolutionResolved && entry.Identity != nil {
			colKey = entry.Identity.Key
		}
	}
	assert.NotEmpty(t, srcKey)
	assert.Equal(t, srcKey, colKey)

	// Sync 2: sess-1 grows on the remote while its remote snapshot does not
	// change (delta is empty). Re-importing must preserve "widgets" rather than
	// regressing to the worktree directory basename ("widgets-wt").
	updatedBody := sess1Body + testjsonl.NewSessionBuilder().
		AddClaudeUser("2026-07-04T10:05:00Z", "second turn in worktree", wtDir).
		AddClaudeAssistant("2026-07-04T10:05:05Z", "finished").
		String()
	require.NoError(t, os.WriteFile(sess1Path, []byte(updatedBody), 0o644))
	future := time.Now().Add(2 * time.Second)
	require.NoError(t, os.Chtimes(sess1Path, future, future))

	runSync()
	s1After, err := collectorDB.GetSession(ctx, "devbox~sess-1")
	require.NoError(t, err)
	assert.Equal(t, "widgets", s1After.Project)
	assert.Equal(t, 4, s1After.MessageCount)

	// Sync 3: a second session lands on disk BEFORE the source daemon indexes it.
	// Collector imports it initially unresolved, then catches up on an idle sync
	// once the source daemon indexes it.
	sess2Path := filepath.Join(projDir, "sess-2.jsonl")
	sess2Body := testjsonl.NewSessionBuilder().
		AddClaudeUser("2026-07-04T11:00:00Z", "late indexed session", wtDir).
		AddClaudeAssistant("2026-07-04T11:00:05Z", "ack").
		String()
	require.NoError(t, os.WriteFile(sess2Path, []byte(sess2Body), 0o644))

	runSync()
	s2Before, err := collectorDB.GetSession(ctx, "devbox~sess-2")
	require.NoError(t, err)
	assert.Equal(t, "widgets_wt", s2Before.Project)

	// Source daemon now indexes sess-2, advancing its snapshot revision.
	sourceEngine2 := syncpkg.NewEngine(ctx, sourceDB, syncpkg.EngineConfig{
		AgentDirs: sourceCfg.AgentDirs,
		Machine:   sourceInstallID,
	})
	sourceStats2 := sourceEngine2.SyncAll(ctx, nil)
	sourceEngine2.Close()
	require.Zero(t, sourceStats2.Failed)

	// Idle sync (no transcript changes) catches up sess-2 from the delta!
	catchUp := runSync()
	assert.True(t, catchUp.ChangedArchive(),
		"a project-detail change alone must count as an archive change so replicas are pushed")
	s2After, err := collectorDB.GetSession(ctx, "devbox~sess-2")
	require.NoError(t, err)
	assert.Equal(t, "widgets", s2After.Project)
	quiet := runSync()
	assert.False(t, quiet.ChangedArchive(), "an unchanged pull must stay quiet")

	colSnaps2, err := collectorDB.ListSessionProjectIdentitySnapshotsByID(ctx, []string{"devbox~sess-2"})
	require.NoError(t, err)
	assert.Equal(t, "https://example.com/acme/widgets.git", colSnaps2["devbox~sess-2"].GitRemote)
	assert.Equal(t, export.WorktreeLinked, colSnaps2["devbox~sess-2"].WorktreeRelationship)
}

type flakyOriginSource struct {
	remotesync.HTTPSource
	failOrigin  atomic.Bool
	restricted  atomic.Bool
	calls       atomic.Int32
	lastRequest remotesync.OriginMetadataRequest
}

func (f *flakyOriginSource) Targets(ctx context.Context) (remotesync.TargetSet, error) {
	targets, err := f.HTTPSource.Targets(ctx)
	targets.CollectionRestricted = f.restricted.Load()
	return targets, err
}

func (f *flakyOriginSource) OriginMetadata(
	ctx context.Context, req remotesync.OriginMetadataRequest,
) (remotesync.OriginMetadataResponse, error) {
	f.calls.Add(1)
	f.lastRequest = req
	if f.failOrigin.Load() {
		return remotesync.OriginMetadataResponse{}, errors.New("temporary origin metadata error")
	}
	return f.HTTPSource.OriginMetadata(ctx, req)
}

func TestRemoteSyncOriginMetadataRetryLegacyAndRebuild(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	root := t.TempDir()
	sourceDataDir := filepath.Join(root, "source-data")
	collectorDataDir := filepath.Join(root, "collector-data")
	require.NoError(t, os.MkdirAll(sourceDataDir, 0o755))
	require.NoError(t, os.MkdirAll(collectorDataDir, 0o755))

	_, wtDir := initTestGitRepoWithWorktree(
		t, filepath.Join(root, "repos"),
		"gadgets", "https://example.com/acme/gadgets.git",
		"gadgets-wt", "feat/retry",
	)
	claudeRoot := filepath.Join(root, "source-claude")
	projDir := filepath.Join(claudeRoot, "-repos-gadgets-wt")
	require.NoError(t, os.MkdirAll(projDir, 0o755))
	require.NoError(t, os.WriteFile(
		filepath.Join(projDir, "sess-r1.jsonl"),
		[]byte(testjsonl.NewSessionBuilder().
			AddClaudeUser("2026-07-05T10:00:00Z", "retry test", wtDir).
			AddClaudeAssistant("2026-07-05T10:00:05Z", "ok").
			String()),
		0o644,
	))

	sourceDB := dbtest.OpenTestDBAt(t, filepath.Join(sourceDataDir, "sessions.db"))
	sourceCfg := config.Config{
		Host:        "127.0.0.1",
		Port:        0,
		DataDir:     sourceDataDir,
		DBPath:      filepath.Join(sourceDataDir, "sessions.db"),
		AuthToken:   "remote-token",
		RequireAuth: true,
		AgentDirs:   map[parser.AgentType][]string{parser.AgentClaude: {claudeRoot}},
	}
	srcEngine := syncpkg.NewEngine(ctx, sourceDB, syncpkg.EngineConfig{
		AgentDirs: sourceCfg.AgentDirs,
		Machine:   "local",
	})
	require.Zero(t, srcEngine.SyncAll(ctx, nil).Failed)
	srcEngine.Close()

	srv := server.New(sourceCfg, sourceDB, nil)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	collectorDB := dbtest.OpenTestDBAt(t, filepath.Join(collectorDataDir, "sessions.db"))
	flaky := &flakyOriginSource{}
	flaky.HTTPSource = remotesync.HTTPSource{URL: ts.URL, Token: "remote-token"}
	flaky.failOrigin.Store(true)

	// Sync 1: origin metadata fetch fails transiently -> transcript sync still
	// succeeds, cursor does not advance.
	p1, err := (remotesync.RemoteSync{
		Host:    "devbox",
		Source:  flaky,
		DB:      collectorDB,
		DataDir: collectorDataDir,
	}).Prepare(ctx)
	require.NoError(t, err)
	_, err = p1.ImportActive(ctx)
	require.NoError(t, err)
	require.NoError(t, p1.Close())

	cursor1, err := collectorDB.LoadRemoteOriginMetadataCursor(ctx, "devbox")
	require.NoError(t, err)
	assert.Zero(t, cursor1.Revision)
	sBefore, err := collectorDB.GetSession(ctx, "devbox~sess-r1")
	require.NoError(t, err)
	assert.Equal(t, "gadgets_wt", sBefore.Project)

	// A restricted refresh must stop before changing the existing mirror.
	mirror := remotesync.MirrorDir(collectorDataDir, "devbox")
	mirrored := remotesync.RemappedDir(mirror, filepath.Join(projDir, "sess-r1.jsonl"))
	before, err := os.ReadFile(mirrored)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(projDir, "sess-r1.jsonl"), []byte("changed"), 0o644))
	flaky.restricted.Store(true)
	_, err = (remotesync.RemoteSync{Host: "devbox", Source: flaky, DB: collectorDB, DataDir: collectorDataDir}).Prepare(ctx)
	require.ErrorContains(t, err, "fetch origin metadata")
	after, err := os.ReadFile(mirrored)
	require.NoError(t, err)
	assert.Equal(t, before, after)
	require.NoError(t, os.WriteFile(filepath.Join(projDir, "sess-r1.jsonl"), before, 0o644))
	flaky.restricted.Store(false)

	// Sync 2 (idle): origin metadata succeeds -> repairs sess-r1 and advances cursor.
	flaky.failOrigin.Store(false)
	p2, err := (remotesync.RemoteSync{
		Host:    "devbox",
		Source:  flaky,
		DB:      collectorDB,
		DataDir: collectorDataDir,
	}).Prepare(ctx)
	require.NoError(t, err)
	_, err = p2.ImportActive(ctx)
	require.NoError(t, err)
	require.NoError(t, p2.Close())

	sAfter, err := collectorDB.GetSession(ctx, "devbox~sess-r1")
	require.NoError(t, err)
	assert.Equal(t, "gadgets", sAfter.Project)
	cursor2, err := collectorDB.LoadRemoteOriginMetadataCursor(ctx, "devbox")
	require.NoError(t, err)
	assert.Positive(t, cursor2.Revision)

	// Legacy mode (no persistent DataDir) also applies origin metadata.
	legacyDB := dbtest.OpenTestDBAt(t, filepath.Join(root, "legacy-collector.db"))
	pLegacy, err := (remotesync.RemoteSync{
		Host:   "devbox",
		Source: remotesync.HTTPSource{URL: ts.URL, Token: "remote-token"},
		DB:     legacyDB,
	}).Prepare(ctx)
	require.NoError(t, err)
	_, err = pLegacy.ImportActive(ctx)
	require.NoError(t, err)
	require.NoError(t, pLegacy.Close())

	sLegacy, err := legacyDB.GetSession(ctx, "devbox~sess-r1")
	require.NoError(t, err)
	assert.Equal(t, "gadgets", sLegacy.Project)
	legacySnaps, err := legacyDB.ListSessionProjectIdentitySnapshotsByID(ctx, []string{"devbox~sess-r1"})
	require.NoError(t, err)
	assert.Equal(t, "https://example.com/acme/gadgets.git", legacySnaps["devbox~sess-r1"].GitRemote)

	// A full rebuild over an archive whose sessions never received origin
	// identity, as on the first sync after an upgrade. Copying historical
	// metadata restores the old unresolved snapshot, so the next sync must
	// receive every identity again and apply it.
	staleDataDir := filepath.Join(root, "stale-collector-data")
	require.NoError(t, os.MkdirAll(staleDataDir, 0o755))
	staleDB := dbtest.OpenTestDBAt(t, filepath.Join(staleDataDir, "sessions.db"))
	failing := &flakyOriginSource{}
	failing.HTTPSource = remotesync.HTTPSource{URL: ts.URL, Token: "remote-token"}
	failing.failOrigin.Store(true)
	pStale, err := (remotesync.RemoteSync{
		Host:    "devbox",
		Source:  failing,
		DB:      staleDB,
		DataDir: staleDataDir,
	}).Prepare(ctx)
	require.NoError(t, err)
	_, err = pStale.ImportActive(ctx)
	require.NoError(t, err)
	require.NoError(t, pStale.Close())
	sStale, err := staleDB.GetSession(ctx, "devbox~sess-r1")
	require.NoError(t, err)
	require.Equal(t, "gadgets_wt", sStale.Project)

	source := remotesync.HTTPSource{URL: ts.URL, Token: "remote-token"}
	rebuiltDB := dbtest.OpenTestDBAt(t, filepath.Join(root, "rebuilt.db"))
	pRebuild, err := (remotesync.RemoteSync{
		Host:    "devbox",
		Source:  source,
		DB:      staleDB,
		DataDir: staleDataDir,
		Full:    true,
	}).Prepare(ctx)
	require.NoError(t, err)
	contrib, err := pRebuild.RebuildContributor(ctx)
	require.NoError(t, err)
	rebuildEngine := syncpkg.NewEngine(ctx, rebuiltDB, contrib.Config)
	rebuildStats := rebuildEngine.SyncAllForceParse(ctx, nil)
	require.Zero(t, rebuildStats.Failed)
	require.NoError(t, contrib.AfterSync(rebuildEngine, rebuiltDB))
	rebuildEngine.Close()
	require.NoError(t, pRebuild.Close())
	require.NoError(t, rebuiltDB.CopySessionMetadataFrom(ctx, staleDB.Path()))
	_, err = rebuiltDB.RestoreSessionProjectsFromIdentitySnapshots(ctx)
	require.NoError(t, err)

	pNext, err := (remotesync.RemoteSync{
		Host:    "devbox",
		Source:  source,
		DB:      rebuiltDB,
		DataDir: staleDataDir,
	}).Prepare(ctx)
	require.NoError(t, err)
	_, err = pNext.ImportActive(ctx)
	require.NoError(t, err)
	require.NoError(t, pNext.Close())

	sRebuilt, err := rebuiltDB.GetSession(ctx, "devbox~sess-r1")
	require.NoError(t, err)
	assert.Equal(t, "gadgets", sRebuilt.Project)
	rebuiltSnaps, err := rebuiltDB.ListSessionProjectIdentitySnapshotsByID(ctx, []string{"devbox~sess-r1"})
	require.NoError(t, err)
	assert.Equal(t, "https://example.com/acme/gadgets.git", rebuiltSnaps["devbox~sess-r1"].GitRemote)
}

// A remote can start advertising a directory whose sessions its archive
// indexed long ago. Their identities are older than the collector's cursor, so
// an incremental request would never return them.
func TestRemoteSyncOriginMetadataResendsWhenRemoteAddsDirectory(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	root := t.TempDir()
	sourceDataDir := filepath.Join(root, "source-data")
	collectorDataDir := filepath.Join(root, "collector-data")
	require.NoError(t, os.MkdirAll(sourceDataDir, 0o755))
	require.NoError(t, os.MkdirAll(collectorDataDir, 0o755))

	_, wtDir := initTestGitRepoWithWorktree(
		t, filepath.Join(root, "repos"),
		"sprockets", "https://example.com/acme/sprockets.git",
		"sprockets-wt", "feat/dirs",
	)
	writeSession := func(claudeRoot, sessionID string) {
		t.Helper()
		projDir := filepath.Join(claudeRoot, "-repos-sprockets-wt")
		require.NoError(t, os.MkdirAll(projDir, 0o755))
		require.NoError(t, os.WriteFile(
			filepath.Join(projDir, sessionID+".jsonl"),
			[]byte(testjsonl.NewSessionBuilder().
				AddClaudeUser("2026-07-06T10:00:00Z", "work in "+sessionID, wtDir).
				AddClaudeAssistant("2026-07-06T10:00:05Z", "ok").
				String()),
			0o644,
		))
	}
	firstRoot := filepath.Join(root, "source-claude-first")
	secondRoot := filepath.Join(root, "source-claude-second")
	writeSession(firstRoot, "sess-first")
	writeSession(secondRoot, "sess-second")

	// The remote's archive indexes both directories from the start.
	bothDirs := map[parser.AgentType][]string{parser.AgentClaude: {firstRoot, secondRoot}}
	sourceDB := dbtest.OpenTestDBAt(t, filepath.Join(sourceDataDir, "sessions.db"))
	srcEngine := syncpkg.NewEngine(ctx, sourceDB, syncpkg.EngineConfig{
		AgentDirs: bothDirs,
		Machine:   "local",
	})
	require.Zero(t, srcEngine.SyncAll(ctx, nil).Failed)
	srcEngine.Close()

	serve := func(dirs map[parser.AgentType][]string) remotesync.HTTPSource {
		t.Helper()
		srv := server.New(config.Config{
			Host:        "127.0.0.1",
			Port:        0,
			DataDir:     sourceDataDir,
			DBPath:      filepath.Join(sourceDataDir, "sessions.db"),
			AuthToken:   "remote-token",
			RequireAuth: true,
			AgentDirs:   dirs,
		}, sourceDB, nil)
		ts := httptest.NewServer(srv.Handler())
		t.Cleanup(ts.Close)
		return remotesync.HTTPSource{URL: ts.URL, Token: "remote-token"}
	}
	collectorDB := dbtest.OpenTestDBAt(t, filepath.Join(collectorDataDir, "sessions.db"))
	runSync := func(source remotesync.HTTPSource) {
		t.Helper()
		prepared, err := (remotesync.RemoteSync{
			Host:    "devbox",
			Source:  source,
			DB:      collectorDB,
			DataDir: collectorDataDir,
		}).Prepare(ctx)
		require.NoError(t, err)
		_, err = prepared.ImportActive(ctx)
		require.NoError(t, err)
		require.NoError(t, prepared.Close())
	}

	// The remote serves only the first directory. The collector receives both
	// identities, has a transcript for one, and records them as received.
	runSync(serve(map[parser.AgentType][]string{parser.AgentClaude: {firstRoot}}))
	first, err := collectorDB.GetSession(ctx, "devbox~sess-first")
	require.NoError(t, err)
	require.Equal(t, "sprockets", first.Project)
	cursor, err := collectorDB.LoadRemoteOriginMetadataCursor(ctx, "devbox")
	require.NoError(t, err)
	require.Positive(t, cursor.Revision)

	// The remote now serves the second directory too. Nothing changed in its
	// archive, so the session's identity only arrives if the collector asks for
	// every identity again.
	runSync(serve(bothDirs))
	second, err := collectorDB.GetSession(ctx, "devbox~sess-second")
	require.NoError(t, err)
	assert.Equal(t, "sprockets", second.Project)
	snaps, err := collectorDB.ListSessionProjectIdentitySnapshotsByID(ctx, []string{"devbox~sess-second"})
	require.NoError(t, err)
	assert.Equal(t, "https://example.com/acme/sprockets.git", snaps["devbox~sess-second"].GitRemote)
}

func TestRemoteSyncOriginMetadataRestrictionTransition(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	root := t.TempDir()
	sourceDataDir := filepath.Join(root, "source-data")
	collectorDataDir := filepath.Join(root, "collector-data")
	require.NoError(t, os.MkdirAll(sourceDataDir, 0o755))
	require.NoError(t, os.MkdirAll(collectorDataDir, 0o755))

	_, wtDir := initTestGitRepoWithWorktree(
		t, filepath.Join(root, "repos"),
		"gadgets", "https://example.com/acme/gadgets.git",
		"gadgets-wt", "feat/retry",
	)
	claudeRoot := filepath.Join(root, "source-claude")
	projDir := filepath.Join(claudeRoot, "-repos-gadgets-wt")
	require.NoError(t, os.MkdirAll(projDir, 0o755))
	require.NoError(t, os.WriteFile(
		filepath.Join(projDir, "sess-r1.jsonl"),
		[]byte(testjsonl.NewSessionBuilder().
			AddClaudeUser("2026-07-05T10:00:00Z", "retry test", wtDir).
			AddClaudeAssistant("2026-07-05T10:00:05Z", "ok").
			String()),
		0o644,
	))

	sourceDB := dbtest.OpenTestDBAt(t, filepath.Join(sourceDataDir, "sessions.db"))
	sourceCfg := config.Config{
		Host:        "127.0.0.1",
		Port:        0,
		DataDir:     sourceDataDir,
		DBPath:      filepath.Join(sourceDataDir, "sessions.db"),
		AuthToken:   "remote-token",
		RequireAuth: true,
		AgentDirs:   map[parser.AgentType][]string{parser.AgentClaude: {claudeRoot}},
	}
	srcEngine := syncpkg.NewEngine(ctx, sourceDB, syncpkg.EngineConfig{
		AgentDirs: sourceCfg.AgentDirs,
		Machine:   "local",
	})
	require.Zero(t, srcEngine.SyncAll(ctx, nil).Failed)
	srcEngine.Close()

	srv := server.New(sourceCfg, sourceDB, nil)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	collectorDB := dbtest.OpenTestDBAt(t, filepath.Join(collectorDataDir, "sessions.db"))
	flaky := &flakyOriginSource{}
	flaky.HTTPSource = remotesync.HTTPSource{URL: ts.URL, Token: "remote-token"}

	// Lifting a restriction must request identities again even if the
	// advertised directories did not change.
	for _, tc := range []struct{ restricted, incremental bool }{{true, false}, {true, true}, {false, false}} {
		flaky.restricted.Store(tc.restricted)
		prepared, prepareErr := (remotesync.RemoteSync{Host: "devbox", Source: flaky, DB: collectorDB, DataDir: collectorDataDir}).Prepare(ctx)
		require.NoError(t, prepareErr)
		if tc.incremental {
			assert.NotEmpty(t, flaky.lastRequest.DatabaseID)
			assert.Positive(t, flaky.lastRequest.AfterRevision)
		} else {
			assert.Equal(t, remotesync.OriginMetadataRequest{}, flaky.lastRequest)
		}
		_, importErr := prepared.ImportActive(ctx)
		require.NoError(t, importErr)
		require.NoError(t, prepared.Close())
	}
}

func collectorOriginMetadataFixture(t *testing.T) (config.Config, *db.DB) {
	t.Helper()
	ctx := t.Context()
	home := t.TempDir()
	personal := filepath.Join(home, "personal#1")
	company := filepath.Join(personal, "company")
	aider := filepath.Join(home, "aider")
	for _, dir := range []string{company, aider} {
		require.NoError(t, os.MkdirAll(dir, 0o700))
	}
	history := filepath.Join(aider, parser.AiderHistoryFileName())
	require.NoError(t, os.WriteFile(history, []byte("# aider\n"), 0o600))
	database := dbtest.OpenTestDBAt(t, filepath.Join(home, "sessions.db"))
	for id, path := range map[string]string{
		"allowed":   filepath.Join(personal, "a.jsonl"),
		"withheld":  filepath.Join(company, "b.jsonl"),
		"missing":   "",
		"aider:run": history + "#0",
	} {
		agent := "claude"
		if id == "aider:run" {
			agent = "aider"
		}
		require.NoError(t, database.UpsertSessionWithProjectIdentity(ctx, db.Session{
			ID: id, FilePath: &path, Project: "widgets", Machine: "local", Agent: agent,
		}, export.ProjectIdentityObservation{
			SessionID: id, Project: "widgets", Machine: "local", RootPath: "/work/widgets",
			GitRemote: "https://example.com/widgets.git", RemoteResolution: export.ProjectResolutionResolved,
			ObservedAt: time.Date(2026, 7, 3, 9, 0, 0, 0, time.UTC),
		}, "widgets"))
	}
	cfg := config.Config{
		Host: "127.0.0.1", DataDir: home, AuthToken: "remote-token", RequireAuth: true,
		AgentDirs: map[parser.AgentType][]string{
			parser.AgentClaude: {personal, company}, parser.AgentAider: {aider},
		},
		RemoteCollection: map[parser.AgentType][]string{
			parser.AgentClaude: {personal}, parser.AgentAider: {aider},
		},
	}
	return cfg, database
}

func TestCollectorOriginMetadataScope(t *testing.T) {
	ctx := t.Context()
	cfg, database := collectorOriginMetadataFixture(t)

	local, err := remotesync.ServeOriginMetadata(ctx, cfg, database, remotesync.OriginMetadataRequest{})
	require.NoError(t, err)
	require.Len(t, local.Sessions, 4)
	ts := httptest.NewServer(server.New(cfg, database, nil).Handler())
	t.Cleanup(ts.Close)
	source := remotesync.HTTPSource{URL: ts.URL, Token: "remote-token"}
	remote, err := source.OriginMetadata(ctx, remotesync.OriginMetadataRequest{})
	require.NoError(t, err)
	var ids []string
	for _, session := range remote.Sessions {
		ids = append(ids, session.SessionID)
	}
	assert.ElementsMatch(t, []string{"allowed", "aider:run"}, ids)
}

func TestCollectorOriginMetadataResendsAfterExclusionLifted(t *testing.T) {
	ctx := t.Context()
	cfg, database := collectorOriginMetadataFixture(t)
	remote, err := remotesync.ServeCollectorOriginMetadata(ctx, cfg, database, remotesync.OriginMetadataRequest{})
	require.NoError(t, err)
	personal := cfg.AgentDirs[parser.AgentClaude][0]

	// Removing a nested exclusion does not change the advertised personal root.
	// The unchanged database cursor must still receive the older identity.
	cfg.AgentDirs[parser.AgentClaude] = []string{personal}
	widened, err := remotesync.ServeCollectorOriginMetadata(ctx, cfg, database, remotesync.OriginMetadataRequest{
		DatabaseID: remote.DatabaseID, AfterRevision: remote.Revision,
	})
	require.NoError(t, err)
	assert.True(t, widened.Full)
	var ids []string
	for _, session := range widened.Sessions {
		ids = append(ids, session.SessionID)
	}
	assert.ElementsMatch(t, []string{"allowed", "withheld", "aider:run"}, ids)
}

func TestCollectorOriginMetadataEmptySelection(t *testing.T) {
	ctx := t.Context()
	home := t.TempDir()
	cfg := config.Config{DataDir: home, RemoteCollection: map[parser.AgentType][]string{}}
	// An invalid archive path proves the empty selection does not open the DB.
	cfg.DBPath = home
	none, err := remotesync.ServeCollectorOriginMetadata(ctx, cfg, nil, remotesync.OriginMetadataRequest{})
	require.NoError(t, err)
	assert.Empty(t, none.Sessions)
}
