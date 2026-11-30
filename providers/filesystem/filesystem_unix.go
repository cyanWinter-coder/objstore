// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

//go:build !windows

package filesystem

import (
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/pkg/errors"
	"golang.org/x/sys/unix"
)

// lockUploadFile takes an exclusive advisory lock on the given temporary upload
// file. The lock is tied to the open file description and is released
// automatically when the file is closed (also when the process dies), which
// lets a later upload distinguish a live upload from a stale leftover.
func lockUploadFile(f *os.File) error {
	return unix.Flock(int(f.Fd()), unix.LOCK_EX)
}

// syncParentDir flushes the directory metadata so that a preceding rename is
// durable even after a crash or power loss.
func syncParentDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// reclaimStaleUploads removes temporary upload files left behind by a process
// that died mid-upload for the given target object. A temp file that is still
// locked belongs to a live upload and is left untouched; an unlocked file can
// only be an orphan, because every upload holds the lock for its whole
// lifetime. The unique random temp names mean a live upload never reuses
// another upload's temp file anyway.
func reclaimStaleUploads(dir, targetBase string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}

	prefix := tmpUploadPrefix + targetBase + tmpUploadSuffix
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), prefix) {
			continue
		}

		path := filepath.Join(dir, entry.Name())
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				continue // Another upload already reclaimed it.
			}
			return err
		}

		// A non-blocking lock attempt succeeds only when no live process holds
		// the file. On failure the temp file is either actively used or the
		// situation is ambiguous: leave it alone and rely on the unique temp
		// names so this upload is never blocked.
		lockErr := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		closeErr := f.Close()
		if lockErr != nil {
			continue
		}
		if closeErr != nil {
			return closeErr
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}
