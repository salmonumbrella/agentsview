//go:build unix

package sshremote

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/remotesync"
)

// Add missing files after the changed transcripts, as if a directory
// disappeared after discovery. This crosses the 4 MiB request boundary
// without writing thousands of files.
type splitManifestSource struct {
	remotesync.Source
	root    string
	batches int
	fail    func()
}

func (s *splitManifestSource) Manifest(ctx context.Context, targets remotesync.TargetSet, visit func(remotesync.ManifestEntry) error) (bool, error) {
	ok, err := s.Source.Manifest(ctx, targets, visit)
	if !ok || err != nil {
		return ok, err
	}
	for i, size := 0, 0; size <= 4<<20; i++ {
		path := filepath.Join(s.root, "zz-removed", fmt.Sprintf("%08d-", i)+strings.Repeat("a", 200))
		if err := visit(remotesync.ManifestEntry{Path: path, Size: 1, MtimeNS: 1}); err != nil {
			return false, err
		}
		size += len(path)
	}
	return true, nil
}

func (s *splitManifestSource) Archive(ctx context.Context, req remotesync.ArchiveRequest) (*remotesync.ArchiveStream, error) {
	if req.DeltaFiles != nil {
		s.batches++
		if s.batches == 2 {
			s.fail()
		}
	}
	return s.Source.Archive(ctx, req)
}

func mirrorContents(t *testing.T, root string) map[string]string {
	t.Helper()
	files := make(map[string]string)
	require.NoError(t, filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		files[path] = string(data)
		return err
	}))
	return files
}

func TestRemoteMirrorLaterBatchFailure(t *testing.T) {
	for _, transport := range []string{"http", "ssh"} {
		t.Run(transport, func(t *testing.T) {
			env := newSourceEnv(t)
			projects := filepath.Dir(filepath.Dir(env.sessionPath))
			stale := filepath.Join(projects, "project-b", "deleted.jsonl")
			rewritten := filepath.Join(projects, "project-e", "replace.jsonl")
			writeSession(t, rewritten, "original")
			writeSession(t, stale, "remove on success")
			writeSession(t, filepath.Join(projects, "project-c", "stable.jsonl"), "unchanged")
			source := &splitManifestSource{root: projects}
			if transport == "ssh" {
				installTestBinary(t, env.ssh.Home, env.build)
				source.Source = env.source()
				source.fail = func() {
					dir := filepath.Join(env.ssh.Home, ".agentsview")
					require.NoError(t, os.MkdirAll(dir, 0o700))
					require.NoError(t, os.WriteFile(filepath.Join(dir, "config.toml"), []byte("remote_collection_sources = 1"), 0o600))
				}
			} else {
				cfg := config.Config{AgentDirs: map[parser.AgentType][]string{parser.AgentClaude: {projects}}}
				targets, err := remotesync.ResolveTargets(t.Context(), cfg)
				require.NoError(t, err)
				ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					remotesync.SetProtocolHeader(w.Header())
					w.Header().Set("Content-Type", "application/json")
					switch r.URL.Path {
					case "/api/v1/remote-sync/targets":
						assert.NoError(t, json.MarshalWrite(w, targets))
					case "/api/v1/remote-sync/manifest":
						manifest, err := remotesync.BuildManifest(r.Context(), targets)
						if assert.NoError(t, err) {
							assert.NoError(t, json.MarshalWrite(w, manifest))
						}
					case "/api/v1/remote-sync/archive":
						var req remotesync.ArchiveRequest
						if !assert.NoError(t, json.UnmarshalRead(r.Body, &req)) {
							return
						}
						plan, err := remotesync.PlanArchive(r.Context(), cfg, req)
						w.Header().Set("Content-Type", "application/x-tar")
						if assert.NoError(t, err) {
							assert.NoError(t, plan.Write(r.Context(), w))
						}
					default:
						http.NotFound(w, r)
					}
				}))
				t.Cleanup(ts.Close)
				source.Source = remotesync.HTTPSource{URL: ts.URL, Token: "remote-token"}
				source.fail = func() { ts.Close() }
			}
			_, err := env.run(t, source.Source)
			require.NoError(t, err)
			root := remotesync.MirrorDir(env.dataDir, sourceTestHost)
			before := mirrorContents(t, root)
			require.Len(t, before, 4)
			writeSession(t, rewritten, "a longer replacement with different bytes")
			require.NoError(t, os.Remove(stale))
			f, err := os.OpenFile(env.sessionPath, os.O_APPEND|os.O_WRONLY, 0)
			require.NoError(t, err)
			_, err = f.WriteString("another line\n")
			require.NoError(t, f.Close())
			require.NoError(t, err)
			writeSession(t, filepath.Join(projects, "project-d", "added.jsonl"), "new file")

			_, err = env.run(t, source)
			require.Error(t, err)
			require.Equal(t, 2, source.batches)
			assert.Equal(t, before, mirrorContents(t, root))
			assert.NoFileExists(t, root+".changes.json")
		})
	}
}
