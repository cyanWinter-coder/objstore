// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

//go:build windows

package filesystem

import "os"

// Windows does not offer flock(2). The lock is only needed to tell a live
// upload apart from a crashed one when reclaiming leftover temporary files,
// and reclaimStaleUploads is a no-op on Windows; temporary upload files carry
// unique random names, so concurrent uploads never share a file and locking is
// not required for correctness of a single upload.
func lockUploadFile(_ *os.File) error {
	return nil
}

// Directory handles are not synchronizable on Windows; the file itself is
// synced before it is published.
func syncParentDir(_ string) error {
	return nil
}

// Stale leftovers cannot be distinguished from live uploads without advisory
// locks on Windows. Unique random temp names keep new uploads unaffected; the
// hidden leftovers are reclaimed by the next prefix delete of their directory.
func reclaimStaleUploads(_, _ string) error {
	return nil
}
