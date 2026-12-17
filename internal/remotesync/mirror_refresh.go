package remotesync

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"

	"go.kenn.io/agentsview/internal/ctxio"
	"go.kenn.io/kit/atomicfile"
)

// All three names belong to one mirror lock and share a filesystem. The
// staged journal is the rollback marker until it becomes the live journal.
type mirrorRefresh struct {
	live, next, previous string
	link                 func(string, string) error
	rename               func(string, string) error
	replace              func(string, string) error
	syncDirectory        func(string) error
}

func newMirrorRefresh(root string) mirrorRefresh {
	return mirrorRefresh{live: root, next: root + ".next", previous: root + ".previous", link: os.Link, rename: atomicfile.RenameNoReplace, replace: atomicfile.Replace, syncDirectory: newMirrorJournalStore().syncDirectory}
}

// recover rolls back any interrupted publish before the manifest comparison.
// A crash after the journal rename only leaves the old tree to remove.
func (r mirrorRefresh) recover() error {
	pending := mirrorJournalPath(r.next)
	if _, err := os.Lstat(pending); err == nil {
		if _, err := loadMirrorChangeJournal(pending); err != nil {
			return err
		}
		// If next is missing, it already replaced live. Move it back out
		// of the way before restoring the previous tree (if any).
		if _, err := os.Lstat(r.next); os.IsNotExist(err) {
			if err := atomicfile.RenameNoReplace(r.live, r.next); err != nil {
				return err
			}
		} else if err != nil {
			return err
		}
		if err := atomicfile.RenameNoReplace(r.previous, r.live); err != nil && !os.IsNotExist(err) {
			return err
		}
		if err := os.Remove(pending); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	return errors.Join(os.RemoveAll(r.next), os.RemoveAll(r.previous))
}

// stage shares unchanged files with the current mirror. Extraction replaces
// directory entries, never writing through a link to the live generation.
func (r mirrorRefresh) stage(ctx context.Context) error {
	if err := os.Mkdir(r.next, 0o700); err != nil {
		return err
	}
	for file, err := range sortedMirrorFiles(r.live) {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		dst := filepath.Join(r.next, file.rel)
		if err := os.MkdirAll(filepath.Dir(dst), extractDirPerm); err != nil {
			return err
		}
		if err := r.link(file.path, dst); err != nil {
			// Some mirror filesystems cannot create hard links.
			if err := copyMirrorFile(ctx, file, dst); err != nil {
				return err
			}
		}
	}
	return nil
}

func copyMirrorFile(ctx context.Context, file mirrorFile, dst string) error {
	in, err := os.Open(file.path)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, extractFilePerm)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, ctxio.Reader{Context: ctx, Reader: in})
	if err = errors.Join(err, out.Close()); err != nil {
		return err
	}
	return os.Chtimes(dst, file.info.ModTime(), file.info.ModTime())
}

// apply stages the entire refresh before publishing either the mirror or
// its import journal. The caller holds the lock through import.
func (r mirrorRefresh) apply(ctx context.Context, prepared *PreparedRemote, journal MirrorChangeJournal, transfer func() error) (retErr error) {
	committed := false
	defer func() {
		if err := r.recover(); err != nil {
			if committed {
				log.Printf("remote sync: clean up committed mirror refresh: %v", err)
			} else {
				retErr = errors.Join(retErr, err)
			}
		}
	}()
	if err := r.stage(ctx); err != nil {
		return fmt.Errorf("stage mirror: %w", err)
	}
	if err := transfer(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	pending := mirrorJournalPath(r.next)
	if err := prepared.replaceJournal(pending, journal); err != nil {
		return fmt.Errorf("stage mirror journal: %w", err)
	}
	if err := r.rename(r.live, r.previous); err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := r.rename(r.next, r.live); err != nil {
		return err
	}
	if err := r.replace(pending, mirrorJournalPath(r.live)); err != nil {
		return err
	}
	committed = true
	if err := r.syncDirectory(filepath.Dir(r.live)); err != nil {
		log.Printf("remote sync: sync committed mirror directory: %v", err)
	}
	return nil
}

func (r mirrorRefresh) deleteFiles(paths []string) error {
	for i, path := range paths {
		rel, err := mirrorRelativeLocalChangePath(r.live, path)
		if err != nil {
			return err
		}
		paths[i] = filepath.Join(r.next, filepath.FromSlash(rel))
	}
	return ApplyMirrorDeletions(r.next, paths)
}
