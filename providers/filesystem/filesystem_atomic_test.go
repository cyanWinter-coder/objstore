// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package filesystem

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/efficientgo/core/testutil"

	"github.com/thanos-io/objstore"
)

// failingReader fails after serving the given number of bytes, simulating a
// network or disk failure in the middle of an upload.
type failingReader struct {
	data []byte
	pos  int
}

func (r *failingReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.ErrUnexpectedEOF
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	if r.pos >= len(r.data) {
		return n, io.ErrUnexpectedEOF
	}
	return n, nil
}

func listDir(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	testutil.Ok(t, err)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func countTmpFiles(t *testing.T, root string) int {
	t.Helper()
	count := 0
	err := filepath.WalkDir(root, func(_ string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && isTmpUploadName(d.Name()) {
			count++
		}
		return nil
	})
	testutil.Ok(t, err)
	return count
}

// TestUpload_AtomicPublish verifies the core contract: while an upload is in
// flight the object and its temporary file are invisible through the bucket
// API, and after the upload completes exactly the complete object is readable.
func TestUpload_AtomicPublish(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	b, err := NewBucket(root)
	testutil.Ok(t, err)

	release := make(chan struct{})
	uploadDone := make(chan error, 1)
	go func() {
		pr, pw := io.Pipe()
		go func() {
			<-release
			_, _ = io.WriteString(pw, "complete object content")
			_ = pw.Close()
		}()
		uploadDone <- b.Upload(ctx, "tenant-a/obj", pr)
	}()

	// Wait until the temporary file exists on disk, i.e. the upload is in flight.
	tenantDir := filepath.Join(root, "tenant-a")
	testutil.Ok(t, waitFor(func() bool {
		return countTmpFiles(t, root) == 1
	}))

	// A reader must not observe the half-written object.
	ok, err := b.Exists(ctx, "tenant-a/obj")
	testutil.Ok(t, err)
	testutil.Equals(t, false, ok)

	var listed []string
	testutil.Ok(t, b.Iter(ctx, "", func(s string) error {
		listed = append(listed, s)
		return nil
	}, objstore.WithRecursiveIter()))
	testutil.Equals(t, 0, len(listed))

	_, err = b.Get(ctx, "tenant-a/obj")
	testutil.NotOk(t, err)
	testutil.Assert(t, b.IsObjNotFoundErr(err), "expected not found error, got %v", err)

	close(release)
	testutil.Ok(t, <-uploadDone)

	// After publication only the real object exists and the content is complete.
	rc, err := b.Get(ctx, "tenant-a/obj")
	testutil.Ok(t, err)
	content, err := io.ReadAll(rc)
	testutil.Ok(t, err)
	testutil.Ok(t, rc.Close())
	testutil.Equals(t, "complete object content", string(content))

	testutil.Equals(t, 0, countTmpFiles(t, root))
	testutil.Equals(t, []string{"obj"}, listDir(t, tenantDir))
}

// TestUpload_FailureRemovesTemporaryFile ensures a failed copy leaves neither
// a published object nor a leftover temporary file.
func TestUpload_FailureRemovesTemporaryFile(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	b, err := NewBucket(root)
	testutil.Ok(t, err)

	err = b.Upload(ctx, "obj", &failingReader{data: []byte("partial data")})
	testutil.NotOk(t, err)

	ok, err := b.Exists(ctx, "obj")
	testutil.Ok(t, err)
	testutil.Equals(t, false, ok)
	testutil.Equals(t, 0, countTmpFiles(t, root))
}

// TestUpload_CancelledContextRemovesTemporaryFile ensures cancellation cleans
// up the temporary content instead of publishing it.
func TestUpload_CancelledContextRemovesTemporaryFile(t *testing.T) {
	root := t.TempDir()
	b, err := NewBucket(root)
	testutil.Ok(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err = b.Upload(ctx, "obj", strings.NewReader("data"))
	testutil.NotOk(t, err)
	testutil.Equals(t, context.Canceled, err)
	testutil.Equals(t, 0, countTmpFiles(t, root))
}

// TestUpload_StaleTemporaryFileIsReclaimed simulates a process dying mid-upload
// (temporary file left on disk, no lock holder) and checks that the next upload
// reclaims it and still publishes a complete object.
func TestUpload_StaleTemporaryFileIsReclaimed(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	b, err := NewBucket(root)
	testutil.Ok(t, err)

	dir := filepath.Join(root, "tenant-a")
	testutil.Ok(t, os.MkdirAll(dir, os.ModePerm))
	stale, err := tmpUploadName(filepath.Join(dir, "obj"))
	testutil.Ok(t, err)
	testutil.Ok(t, os.WriteFile(stale, []byte("half-written"), 0o600))

	testutil.Ok(t, b.Upload(ctx, "tenant-a/obj", strings.NewReader("full data")))

	rc, err := b.Get(ctx, "tenant-a/obj")
	testutil.Ok(t, err)
	content, err := io.ReadAll(rc)
	testutil.Ok(t, err)
	testutil.Ok(t, rc.Close())
	testutil.Equals(t, "full data", string(content))
	testutil.Equals(t, 0, countTmpFiles(t, root))
}

// TestUpload_LiveTemporaryFileIsNotReclaimed holds a lock on a temporary file
// to emulate a concurrent live upload and verifies reclaim leaves it alone
// while the new upload still succeeds through its own unique temp file.
func TestUpload_LiveTemporaryFileIsNotReclaimed(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	b, err := NewBucket(root)
	testutil.Ok(t, err)

	dir := filepath.Join(root, "tenant-a")
	testutil.Ok(t, os.MkdirAll(dir, os.ModePerm))
	live, err := tmpUploadName(filepath.Join(dir, "obj"))
	testutil.Ok(t, err)
	f, err := os.OpenFile(live, os.O_RDWR|os.O_CREATE, 0o600)
	testutil.Ok(t, err)
	defer func() {
		_ = f.Close()
		_ = os.Remove(live)
	}()
	testutil.Ok(t, lockUploadFile(f))

	testutil.Ok(t, b.Upload(ctx, "tenant-a/obj", strings.NewReader("full data")))

	// The locked temp file of the "live" upload survives untouched.
	testutil.Equals(t, 1, countTmpFiles(t, root))
	_, err = os.Stat(live)
	testutil.Ok(t, err)
}

// TestIter_SkipsTemporaryFiles ensures listings never expose unpublished
// temporary files, including files whose base name resembles a real object.
func TestIter_SkipsTemporaryFiles(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	b, err := NewBucket(root)
	testutil.Ok(t, err)

	testutil.Ok(t, b.Upload(ctx, "tenant-a/published", strings.NewReader("ok")))
	// An object whose name contains the temp marker must still be treated as a
	// real object: the marker is only recognized in the file's own base name.
	testutil.Ok(t, b.Upload(ctx, "tenant-a/weird.tmp-name", strings.NewReader("also ok")))

	// Simulate an in-progress upload in a sibling tenant and in the same dir.
	testutil.Ok(t, os.MkdirAll(filepath.Join(root, "tenant-b"), os.ModePerm))
	stale, err := tmpUploadName(filepath.Join(root, "tenant-b", "obj"))
	testutil.Ok(t, err)
	testutil.Ok(t, os.WriteFile(stale, []byte("x"), 0o600))
	other, err := tmpUploadName(filepath.Join(root, "tenant-a", "inflight"))
	testutil.Ok(t, err)
	testutil.Ok(t, os.WriteFile(other, []byte("y"), 0o600))

	var seen []string
	testutil.Ok(t, b.Iter(ctx, "", func(s string) error {
		seen = append(seen, s)
		return nil
	}, objstore.WithRecursiveIter()))

	testutil.Equals(t, []string{
		"tenant-a/published",
		"tenant-a/weird.tmp-name",
	}, seen)
}

// TestDelete_TemporaryFilesAndTenantIsolation checks that a prefix delete
// removes in-progress temporary files under the prefix but never touches
// objects of another tenant.
func TestDelete_TemporaryFilesAndTenantIsolation(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	b, err := NewBucket(root)
	testutil.Ok(t, err)

	testutil.Ok(t, b.Upload(ctx, "tenant-a/obj", strings.NewReader("a")))
	testutil.Ok(t, b.Upload(ctx, "tenant-b/obj", strings.NewReader("b")))

	tmpA, err := tmpUploadName(filepath.Join(root, "tenant-a", "obj"))
	testutil.Ok(t, err)
	testutil.Ok(t, os.WriteFile(tmpA, []byte("half"), 0o600))

	testutil.Ok(t, b.Delete(ctx, "tenant-a"))

	// Tenant A, including its stale temporary content, is fully gone.
	_, err = os.Stat(filepath.Join(root, "tenant-a"))
	testutil.Assert(t, os.IsNotExist(err), "tenant-a directory should be removed, got %v", err)

	// Tenant B's object is untouched.
	rc, err := b.Get(ctx, "tenant-b/obj")
	testutil.Ok(t, err)
	content, err := io.ReadAll(rc)
	testutil.Ok(t, err)
	testutil.Ok(t, rc.Close())
	testutil.Equals(t, "b", string(content))
}

// TestUpload_ConcurrentUploadAndDelete races publication against deletion and
// requires every observed state to be either the complete object or a clean
// not-found: no permanent half-state may ever be visible.
func TestUpload_ConcurrentUploadAndDelete(t *testing.T) {
	const runs = 200
	ctx := context.Background()

	for r := 0; r < runs; r++ {
		b, err := NewBucket(t.TempDir())
		testutil.Ok(t, err)

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)

		go func() {
			defer wg.Done()
			<-start
			_ = b.Upload(ctx, "sub/obj", bytes.NewReader([]byte("payload")))
		}()
		go func() {
			defer wg.Done()
			<-start
			_ = b.Delete(ctx, "sub/obj")
		}()

		close(start)
		wg.Wait()

		// The only legal end states: either no object, or the full object.
		ok, err := b.Exists(ctx, "sub/obj")
		testutil.Ok(t, err)
		if ok {
			rc, gErr := b.Get(ctx, "sub/obj")
			testutil.Ok(t, gErr)
			content, rErr := io.ReadAll(rc)
			testutil.Ok(t, rErr)
			testutil.Ok(t, rc.Close())
			testutil.Equals(t, "payload", string(content))
		}

		// No temporary file may survive a completed operation.
		testutil.Equals(t, 0, countTmpFiles(t, b.rootDir))
	}
}

// TestUpload_PublishedFilePermissions verifies the published object keeps the
// conventional umask-controlled permissions, so unrelated processes can read
// it like any regular file.
func TestUpload_PublishedFilePermissions(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	b, err := NewBucket(root)
	testutil.Ok(t, err)

	testutil.Ok(t, b.Upload(ctx, "obj", strings.NewReader("data")))

	info, err := os.Stat(filepath.Join(root, "obj"))
	testutil.Ok(t, err)
	testutil.Equals(t, os.FileMode(0o644), info.Mode().Perm())
}

var errWaitTimeout = errors.New("timed out waiting for condition")

const (
	pollInterval = 10 * time.Millisecond
	waitTimeout  = 5 * time.Second
)

// waitFor polls cond until it becomes true or the timeout elapses.
func waitFor(cond func() bool) error {
	deadline := time.Now().Add(waitTimeout)
	for time.Now().Before(deadline) {
		if cond() {
			return nil
		}
		time.Sleep(pollInterval)
	}
	return errWaitTimeout
}
