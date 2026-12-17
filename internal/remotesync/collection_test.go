package remotesync

import (
	"bytes"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/parser"
)

func TestRemoteCollectionExcludesNestedSources(t *testing.T) {
	cfg, root := serveTestConfig(t)
	company := filepath.Join(root, "company")
	writeServeTestSession(t, root)
	writeServeTestSession(t, company)
	personal := filepath.Join(root, "project-a", "session.jsonl")
	private := filepath.Join(company, "project-a", "session.jsonl")
	cfg.AgentDirs[parser.AgentClaude] = []string{root, company}
	all, err := ResolveTargets(t.Context(), cfg)
	require.NoError(t, err)
	cfg.RemoteCollection = map[parser.AgentType][]string{parser.AgentClaude: {root}}
	targets, err := ResolveTargets(t.Context(), cfg)
	require.NoError(t, err)
	wire, err := json.Marshal(targets)
	require.NoError(t, err)
	assert.NotContains(t, string(wire), "company")
	var request TargetSet
	require.NoError(t, json.Unmarshal(wire, &request))
	manifest, err := ServeManifest(t.Context(), cfg, request)
	require.NoError(t, err)
	require.Len(t, manifest.Files, 1)
	assert.Equal(t, personal, manifest.Files[0].Path)
	_, err = ServeManifest(t.Context(), cfg, all)
	require.ErrorIs(t, err, ErrTargetNotAllowed)
	_, err = PlanArchive(t.Context(), cfg, ArchiveRequest{TargetSet: all})
	require.ErrorIs(t, err, ErrTargetNotAllowed)
	_, err = PlanArchive(t.Context(), cfg, ArchiveRequest{TargetSet: request, DeltaFiles: []string{personal, private}})
	require.ErrorIs(t, err, ErrFileNotAllowed)

	for _, delta := range [][]string{nil, {personal}} {
		plan, err := PlanArchive(t.Context(), cfg, ArchiveRequest{TargetSet: request, DeltaFiles: delta})
		require.NoError(t, err)
		var archive bytes.Buffer
		require.NoError(t, plan.Write(t.Context(), &archive))
		dst := t.TempDir()
		_, err = ExtractTarStream(t.Context(), &archive, dst)
		require.NoError(t, err)
		assert.FileExists(t, RemappedDir(dst, personal))
		assert.NoFileExists(t, RemappedDir(dst, private))
	}
}

func TestRemoteCollectionWithholdsSharedIndex(t *testing.T) {
	cfg, root := serveTestConfig(t)
	sessions := filepath.Join(root, "sessions")
	archived := filepath.Join(root, "archived_sessions")
	index := filepath.Join(root, "session_index.jsonl")
	writeServeTestSession(t, sessions)
	writeServeTestSession(t, archived)
	require.NoError(t, os.WriteFile(index, []byte("private title"), 0o600))
	cfg.AgentDirs[parser.AgentCodex] = []string{sessions, archived}
	cfg.RemoteCollection = map[parser.AgentType][]string{parser.AgentClaude: {root}, parser.AgentCodex: {sessions}}
	targets, err := ResolveTargets(t.Context(), cfg)
	require.NoError(t, err)
	assert.Equal(t, []string{root}, targets.Dirs[parser.AgentClaude])
	assert.Empty(t, targets.Dirs[parser.AgentCodex])
	assert.Empty(t, targets.AllExtraFiles())
	manifest, err := BuildManifest(t.Context(), targets)
	require.NoError(t, err)
	assert.Empty(t, manifest.Files)
	_, ok := SelectAllowedFiles(targets, []string{index})
	assert.False(t, ok)
	var buf bytes.Buffer
	require.NoError(t, WriteArchive(t.Context(), &buf, targets))
	assert.NotContains(t, buf.String(), "private title")
}

func TestRemoteCollectionWithholdsHermesCompanions(t *testing.T) {
	cfg, root := serveTestConfig(t)
	sessions := filepath.Join(root, "sessions")
	state := filepath.Join(root, "state.db")
	writeServeTestSession(t, sessions)
	require.NoError(t, os.WriteFile(state, []byte("private state"), 0o600))
	require.NoError(t, os.WriteFile(state+"-wal", []byte("private wal"), 0o600))
	cfg.AgentDirs[parser.AgentHermes] = []string{sessions, state}
	cfg.RemoteCollection = map[parser.AgentType][]string{parser.AgentClaude: {root}, parser.AgentHermes: {sessions}}
	targets, err := ResolveTargets(t.Context(), cfg)
	require.NoError(t, err)
	assert.Empty(t, targets.Dirs[parser.AgentHermes])
	assert.Empty(t, targets.AllExtraFiles())
	manifest, err := BuildManifest(t.Context(), targets)
	require.NoError(t, err)
	assert.Empty(t, manifest.Files)
	for _, file := range []string{state, state + "-wal", filepath.Join(sessions, "project-a", "session.jsonl")} {
		_, ok := SelectAllowedFiles(targets, []string{file})
		assert.False(t, ok)
	}
}
