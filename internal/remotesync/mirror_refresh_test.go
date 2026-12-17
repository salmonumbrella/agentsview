package remotesync

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMirrorRefreshCopyFallbackAndTransferFailure(t *testing.T) {
	root := filepath.Join(t.TempDir(), "mirror")
	require.NoError(t, os.Mkdir(root, 0o700))
	path := filepath.Join(root, "session.jsonl")
	require.NoError(t, os.WriteFile(path, []byte("old"), 0o600))
	timestamp := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	require.NoError(t, os.Chtimes(path, timestamp, timestamp))
	r := newMirrorRefresh(root)
	r.link = func(string, string) error { return errors.New("links unsupported") }
	prepared := &PreparedRemote{replaceJournal: replaceMirrorChangeJournal}
	err := r.apply(t.Context(), prepared, MirrorChangeJournal{Version: mirrorJournalVersion}, func() error {
		staged := filepath.Join(r.next, "session.jsonl")
		data, readErr := os.ReadFile(staged)
		require.NoError(t, readErr)
		require.Equal(t, "old", string(data))
		info, statErr := os.Stat(staged)
		require.NoError(t, statErr)
		require.True(t, timestamp.Equal(info.ModTime()))
		require.NoError(t, os.WriteFile(staged, []byte("new"), 0o600))
		return errors.New("later batch failed")
	})
	require.ErrorContains(t, err, "later batch failed")
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "old", string(data))
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.True(t, timestamp.Equal(info.ModTime()))
	require.NoDirExists(t, r.next)
}

func TestMirrorRefreshSharesUnchangedFiles(t *testing.T) {
	root := filepath.Join(t.TempDir(), "mirror")
	require.NoError(t, os.Mkdir(root, 0o700))
	path := filepath.Join(root, "session.jsonl")
	require.NoError(t, os.WriteFile(path, []byte("old"), 0o600))
	probe := root + ".probe"
	if err := os.Link(path, probe); err != nil {
		t.Skipf("hard links unavailable: %v", err)
	}
	require.NoError(t, os.Remove(probe))
	r := newMirrorRefresh(root)
	require.NoError(t, r.stage(t.Context()))
	before, err := os.Stat(path)
	require.NoError(t, err)
	after, err := os.Stat(filepath.Join(r.next, "session.jsonl"))
	require.NoError(t, err)
	require.True(t, os.SameFile(before, after))
}

func TestMirrorRefreshPublicationFailures(t *testing.T) {
	for _, step := range []string{"previous", "live", "journal", "sync"} {
		t.Run(step, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "mirror")
			require.NoError(t, os.Mkdir(root, 0o700))
			path := filepath.Join(root, "session")
			require.NoError(t, os.WriteFile(path, []byte("old"), 0o600))
			oldJournal := []byte("old journal")
			require.NoError(t, os.WriteFile(mirrorJournalPath(root), oldJournal, 0o600))
			r := newMirrorRefresh(root)
			rename := r.rename
			r.rename = func(from, to string) error {
				if (step == "previous" && from == r.live) || (step == "live" && from == r.next) {
					return errors.New("injected rename failure")
				}
				return rename(from, to)
			}
			if step == "journal" {
				r.replace = func(string, string) error { return errors.New("injected journal failure") }
			}
			if step == "sync" {
				r.syncDirectory = func(string) error { return errors.New("injected sync failure") }
			}
			prepared := &PreparedRemote{replaceJournal: replaceMirrorChangeJournal}
			err := r.apply(t.Context(), prepared, MirrorChangeJournal{Version: mirrorJournalVersion}, func() error {
				staged := filepath.Join(r.next, "session")
				require.NoError(t, os.Remove(staged))
				return os.WriteFile(staged, []byte("new"), 0o600)
			})
			if step == "sync" {
				require.NoError(t, err)
				content, readErr := os.ReadFile(path)
				require.NoError(t, readErr)
				require.Equal(t, "new", string(content))
			} else {
				require.Error(t, err)
				content, readErr := os.ReadFile(path)
				require.NoError(t, readErr)
				require.Equal(t, "old", string(content))
				journal, readErr := os.ReadFile(mirrorJournalPath(root))
				require.NoError(t, readErr)
				require.Equal(t, oldJournal, journal)
			}
		})
	}
}

func TestMirrorRefreshRejectsFutureJournal(t *testing.T) {
	for _, nextExists := range []bool{true, false} {
		t.Run(fmt.Sprintf("next-exists-%t", nextExists), func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "mirror")
			r := newMirrorRefresh(root)
			require.NoError(t, os.Mkdir(root, 0o700))
			require.NoError(t, os.WriteFile(filepath.Join(root, "session"), []byte("live"), 0o600))
			require.NoError(t, os.Mkdir(r.previous, 0o700))
			require.NoError(t, os.WriteFile(filepath.Join(r.previous, "session"), []byte("previous"), 0o600))
			if nextExists {
				require.NoError(t, os.Mkdir(r.next, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(r.next, "session"), []byte("staged"), 0o600))
			}
			pending := []byte(fmt.Sprintf(`{"version":%d}`, mirrorJournalVersion+1))
			require.NoError(t, os.WriteFile(mirrorJournalPath(r.next), pending, 0o600))
			require.ErrorIs(t, r.recover(), ErrUnsupportedMirrorJournal)
			for dir, want := range map[string]string{root: "live", r.previous: "previous"} {
				got, err := os.ReadFile(filepath.Join(dir, "session"))
				require.NoError(t, err)
				require.Equal(t, want, string(got))
			}
			if nextExists {
				got, err := os.ReadFile(filepath.Join(r.next, "session"))
				require.NoError(t, err)
				require.Equal(t, "staged", string(got))
			} else {
				require.NoDirExists(t, r.next)
			}
			got, err := os.ReadFile(mirrorJournalPath(r.next))
			require.NoError(t, err)
			require.Equal(t, pending, got)
		})
	}
}
