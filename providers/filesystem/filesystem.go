// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package filesystem

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/efficientgo/core/errcapture"
	"github.com/pkg/errors"
	"github.com/pkg/xattr"
	"gopkg.in/yaml.v2"

	"github.com/thanos-io/objstore"
)

var errConditionNotMet = errors.New("filesystem: upload condition not met")

const (
	xAttrKey = "user.thanos.objstore.sha256sum"

	// tmpUploadPrefix marks files that are still being written and have not
	// been published yet. Every temporary upload file lives in the same
	// directory as its target object, starts with this reserved leading dot
	// prefix and carries a unique random suffix, e.g. ".obj.tmp-8f1c2a3b...".
	// The leading dot keeps them out of the way of regular tooling and, since
	// object names map directly to file names, a real object can never be
	// mistaken for an in-progress upload.
	tmpUploadPrefix = "."
	tmpUploadSuffix = ".tmp-"
)

// tmpUploadName returns a unique name for the temporary file of an upload
// targeting targetPath. It stays in the same directory as the target, which
// keeps the final publish an atomic same-filesystem rename.
func tmpUploadName(targetPath string) (string, error) {
	// 8 random bytes encoded as hex are enough to make a collision practically
	// impossible while keeping the name human-readable for debugging.
	suffix, err := randomHexSuffix(8)
	if err != nil {
		return "", err
	}
	return filepath.Join(filepath.Dir(targetPath), tmpUploadPrefix+filepath.Base(targetPath)+tmpUploadSuffix+suffix), nil
}

// isTmpUploadName reports whether name denotes an unpublished temporary
// upload file rather than a real object. The check matches the full
// ".<base>.tmp-<suffix>" pattern on the file's base name, so an object whose
// name merely contains ".tmp-" is still listed as a real object.
func isTmpUploadName(name string) bool {
	base := filepath.Base(name)
	if !strings.HasPrefix(base, tmpUploadPrefix) {
		return false
	}
	base = strings.TrimPrefix(base, tmpUploadPrefix)
	idx := strings.Index(base, tmpUploadSuffix)
	if idx < 0 {
		return false
	}
	// A temporary file has non-empty content both before (object base name)
	// and after (random suffix) the marker.
	return idx > 0 && len(base[idx+len(tmpUploadSuffix):]) > 0
}

// randomHexSuffix returns n random bytes encoded as a hex string.
func randomHexSuffix(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", errors.Wrap(err, "generate temporary upload file name")
	}
	return hex.EncodeToString(b), nil
}

// Config stores the configuration for storing and accessing blobs in filesystem.
type Config struct {
	Directory string `yaml:"directory"`
}

// Bucket implements the objstore.Bucket interfaces against filesystem that binary runs on.
// Methods from Bucket interface are thread-safe. Objects are assumed to be immutable.
// NOTE: It does not follow symbolic links.
type Bucket struct {
	rootDir string
}

// NewBucketFromConfig returns a new filesystem.Bucket from config.
func NewBucketFromConfig(conf []byte) (*Bucket, error) {
	var c Config
	if err := yaml.Unmarshal(conf, &c); err != nil {
		return nil, err
	}
	if c.Directory == "" {
		return nil, errors.New("missing directory for filesystem bucket")
	}
	return NewBucket(c.Directory)
}

// NewBucket returns a new filesystem.Bucket.
func NewBucket(rootDir string) (*Bucket, error) {
	absDir, err := filepath.Abs(rootDir)
	if err != nil {
		return nil, err
	}
	return &Bucket{rootDir: absDir}, nil
}

func (b *Bucket) Provider() objstore.ObjProvider { return objstore.FILESYSTEM }

func (b *Bucket) SupportedIterOptions() []objstore.IterOptionType {
	return []objstore.IterOptionType{objstore.Recursive, objstore.UpdatedAt, objstore.Size, objstore.Version}
}

func (b *Bucket) IterWithAttributes(ctx context.Context, dir string, f func(attrs objstore.IterObjectAttributes) error, options ...objstore.IterOption) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	if err := objstore.ValidateIterOptions(b.SupportedIterOptions(), options...); err != nil {
		return err
	}

	params := objstore.ApplyIterOptions(options...)
	absDir := filepath.Join(b.rootDir, dir)
	info, err := os.Stat(absDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return errors.Wrapf(err, "stat %s", absDir)
	}
	if !info.IsDir() {
		return nil
	}

	files, err := os.ReadDir(absDir)
	if err != nil {
		return err
	}
	for _, file := range files {
		// Temporary upload files are not published objects: a reader must
		// never observe a half-written upload through listings.
		if isTmpUploadName(file.Name()) {
			continue
		}

		name := filepath.Join(dir, file.Name())

		if file.IsDir() {
			empty, err := isDirEmpty(filepath.Join(absDir, file.Name()))
			if err != nil {
				return err
			}

			if empty {
				// Skip empty directories.
				continue
			}

			name += objstore.DirDelim

			if params.Recursive {
				// Recursively list files in the subdirectory.
				if err := b.IterWithAttributes(ctx, name, f, options...); err != nil {
					return err
				}

				// The callback f() has already been called for the subdirectory
				// files so we should skip to next filesystem entry.
				continue
			}
		}

		attrs := objstore.IterObjectAttributes{
			Name: name,
		}
		if params.LastModified || params.Size {
			absPath := filepath.Join(absDir, file.Name())
			stat, err := os.Stat(absPath)
			if err != nil {
				return errors.Wrapf(err, "stat %s", name)
			}
			if params.LastModified {
				attrs.SetLastModified(stat.ModTime())
			}
			if params.Size && !file.IsDir() {
				attrs.SetSize(stat.Size())
			}
		}
		if params.Version && !file.IsDir() {
			attrs.SetVersion(b.version(name))
		}
		if err := f(attrs); err != nil {
			return err
		}
	}
	return nil
}

// Iter calls f for each entry in the given directory. The argument to f is the full
// object name including the prefix of the inspected directory.
func (b *Bucket) Iter(ctx context.Context, dir string, f func(string) error, opts ...objstore.IterOption) error {
	// Only include recursive option since attributes are not used in this method.
	var filteredOpts []objstore.IterOption
	for _, opt := range opts {
		if opt.Type == objstore.Recursive {
			filteredOpts = append(filteredOpts, opt)
			break
		}
	}

	return b.IterWithAttributes(ctx, dir, func(attrs objstore.IterObjectAttributes) error {
		return f(attrs.Name)
	}, filteredOpts...)
}

// Get returns a reader for the given object name.
func (b *Bucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	return b.GetRange(ctx, name, 0, -1)
}

type rangeReaderCloser struct {
	io.Reader
	f *os.File
}

func (r *rangeReaderCloser) Close() error {
	return r.f.Close()
}

// Attributes returns information about the specified object. Only returns the version metadata if the object was written with a supported version.
func (b *Bucket) Attributes(ctx context.Context, name string) (objstore.ObjectAttributes, error) {
	if ctx.Err() != nil {
		return objstore.ObjectAttributes{}, ctx.Err()
	}

	file := filepath.Join(b.rootDir, name)
	stat, err := os.Stat(file)
	if err != nil {
		return objstore.ObjectAttributes{}, errors.Wrapf(err, "stat %s", file)
	}

	if !slices.Contains(b.SupportedObjectUploadOptions(), objstore.IfMatch) && !slices.Contains(b.SupportedObjectUploadOptions(), objstore.IfNotMatch) {
		return objstore.ObjectAttributes{
			Size:         stat.Size(),
			LastModified: stat.ModTime(),
		}, nil
	}

	return objstore.ObjectAttributes{
		Size:         stat.Size(),
		LastModified: stat.ModTime(),
		Version:      b.version(name),
	}, nil
}

// version returns the object's version that is stored in extended attributes. Returns nil if not found.
func (b *Bucket) version(name string) *objstore.ObjectVersion {
	if !xattr.XATTR_SUPPORTED {
		return nil
	}
	chkSum := b.checksum(name)
	if chkSum == "" {
		return nil
	}
	return &objstore.ObjectVersion{
		Type:  objstore.ETag,
		Value: chkSum,
	}
}

// GetRange returns a new range reader for the given object name and range.
func (b *Bucket) GetRange(ctx context.Context, name string, off, length int64) (io.ReadCloser, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	if name == "" {
		return nil, errors.New("object name is empty")
	}

	var (
		file = filepath.Join(b.rootDir, name)
		stat os.FileInfo
		err  error
	)
	if stat, err = os.Stat(file); err != nil {
		return nil, errors.Wrapf(err, "stat %s", file)
	}

	f, err := os.OpenFile(filepath.Clean(file), os.O_RDONLY, 0600)
	if err != nil {
		return nil, err
	}

	var newOffset int64
	if off > 0 {
		newOffset, err = f.Seek(off, 0)
		if err != nil {
			return nil, errors.Wrapf(err, "seek %v", off)
		}
	}

	size := stat.Size() - newOffset
	if length == -1 {
		return objstore.ObjectSizerReadCloser{
			ReadCloser: f,
			Size: func() (int64, error) {
				return size, nil
			},
		}, nil
	}

	return objstore.ObjectSizerReadCloser{
		ReadCloser: &rangeReaderCloser{
			Reader: io.LimitReader(f, length),
			f:      f,
		},
		Size: func() (int64, error) {
			return min(length, size), nil
		},
	}, nil
}

// Exists checks if the given directory exists in memory.
func (b *Bucket) Exists(ctx context.Context, name string) (bool, error) {
	if ctx.Err() != nil {
		return false, ctx.Err()
	}

	info, err := os.Stat(filepath.Join(b.rootDir, name))
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, errors.Wrapf(err, "stat %s", filepath.Join(b.rootDir, name))
	}
	return !info.IsDir(), nil
}

// Upload writes the contents of r to the object with the given name.
//
// The data is first written to a unique temporary file in the same directory
// as the target. It is fsynced and closed before being published atomically
// with rename, so readers can only ever observe a complete object or no object
// at all. On failure or cancellation the temporary file is removed, and a
// leftover from a crashed process is left as an unlisted stale file that the
// next upload reclaims; it never becomes visible through Get, Exists or Iter.
func (b *Bucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) (err error) {
	if err := objstore.ValidateUploadOptions(b.SupportedObjectUploadOptions(), opts...); err != nil {
		return err
	}

	if ctx.Err() != nil {
		return ctx.Err()
	}

	params := objstore.ApplyObjectUploadOptions(opts...)

	file := filepath.Join(b.rootDir, name)
	dir := filepath.Dir(file)
	if err := os.MkdirAll(dir, os.ModePerm); err != nil {
		return errors.Wrapf(err, "create directory for %s", name)
	}

	// Reclaim leftovers of uploads whose process died before publishing. They
	// are hidden from listings either way, but removing them bounds on-disk
	// garbage and guarantees no half-state can accumulate for this object.
	if err := reclaimStaleUploads(dir, filepath.Base(file)); err != nil {
		return errors.Wrapf(err, "reclaim stale temporary upload files for %s", name)
	}

	tmpName, err := tmpUploadName(file)
	if err != nil {
		return err
	}

	// O_EXCL makes sure each upload owns a fresh temporary file instead of
	// writing onto a leftover from a crashed process. The unique random suffix
	// makes a name collision practically impossible for live uploads.
	tmp, err := os.OpenFile(tmpName, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o666)
	if err != nil {
		return errors.Wrapf(err, "create temporary upload file for %s", name)
	}

	// The lock marks the temporary file as owned by a live process. If the
	// process died while uploading, the kernel released the lock, so reclaiming
	// such a stale file never blocks forever. It also serializes any rare
	// reuse of the same temporary file name.
	if err := lockUploadFile(tmp); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}

	// From here on every failure path must remove the temporary file so that
	// neither half-written data nor empty directories linger behind.
	defer errcapture.Do(&err, func() error {
		if rmErr := os.Remove(tmpName); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			return rmErr
		}
		return nil
	}, "remove temporary upload file")
	defer errcapture.Do(&err, tmp.Close, "close temporary upload file")

	// Evaluate the conditional write options against the current state of the
	// target object while holding the temporary file lock.
	exists := true
	if _, statErr := os.Stat(file); statErr != nil {
		if !errors.Is(statErr, fs.ErrNotExist) {
			return statErr
		}
		exists = false
	}
	if err := b.checkConditions(name, params, exists); err != nil {
		return err
	}

	var writer io.Writer = tmp
	h := sha256.New()
	if xattr.XATTR_SUPPORTED {
		writer = io.MultiWriter(tmp, h)
	}
	if _, err := io.Copy(writer, r); err != nil {
		return errors.Wrapf(err, "copy to temporary file for %s", name)
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if xattr.XATTR_SUPPORTED {
		if err := xattr.Set(tmpName, xAttrKey, h.Sum(nil)); err != nil {
			return errors.Wrapf(err, "set checksum for %s", name)
		}
	}

	// Flush the data and the checksum to disk before publishing. A rename only
	// changes directory metadata, so without this sync a crash could leave the
	// published object pointing at unwritten or truncated blocks.
	if err := tmp.Sync(); err != nil {
		return errors.Wrapf(err, "sync temporary upload file for %s", name)
	}
	if err := tmp.Close(); err != nil {
		return errors.Wrapf(err, "close temporary upload file for %s", name)
	}

	if params.IfNotExists {
		// Use a hard link so the move fails atomically if the target already
		// exists, guaranteeing IfNotExists semantics. The temporary file stays
		// in place and is removed by the deferred cleanup.
		if err := os.Link(tmpName, file); err != nil {
			if errors.Is(err, fs.ErrExist) {
				return errConditionNotMet
			}
			return errors.Wrapf(err, "publish %s", name)
		}
		return b.syncParent(file)
	}

	// Atomic on unix and same-directory (hence same mount) on every platform;
	// replaces any existing object in a single metadata operation, so a
	// concurrent reader or deleter observes either the old or the new object,
	// never a partial one.
	if err := os.Rename(tmpName, file); err != nil {
		return errors.Wrapf(err, "publish %s", name)
	}
	return b.syncParent(file)
}

// syncParent flushes the parent directory metadata after a publish so that the
// new directory entry survives a crash or power loss.
func (b *Bucket) syncParent(file string) error {
	if err := syncParentDir(filepath.Dir(file)); err != nil {
		return errors.Wrapf(err, "sync parent directory of %s", file)
	}
	return nil
}

// checksum reads an X-Attr for the checksum property if it was written with the file, or empty string if it was not.
// Does not check if X-Attrs are supported on the host - this must be done by the caller.
func (b *Bucket) checksum(name string) string {
	file := filepath.Join(b.rootDir, name)
	bytes, err := xattr.Get(file, xAttrKey)
	if err != nil {
		return "" // Legacy filesystem buckets would just return empty string for the version (until objects updated).
	}
	return string(bytes)
}

func (b *Bucket) checkConditions(name string, params objstore.UploadObjectParams, exists bool) error {
	if params.IfNotExists && exists {
		return errConditionNotMet
	}
	if params.Condition != nil && !exists && !params.IfNotMatch {
		return errConditionNotMet
	}
	if params.Condition != nil && exists {
		if params.Condition.Type != objstore.ETag {
			return errConditionNotMet
		}
		chkSum := b.checksum(name)
		if chkSum == "" {
			return nil
		}
		if params.IfNotMatch && chkSum == params.Condition.Value {
			return errConditionNotMet
		} else if !params.IfNotMatch && chkSum != params.Condition.Value {
			return errConditionNotMet
		}
	}
	//... if the file doesn't exist, and it's an IfNotMatch, that's always fine.
	return nil
}

func (b *Bucket) SupportedObjectUploadOptions() []objstore.ObjectUploadOptionType {
	if xattr.XATTR_SUPPORTED {
		return []objstore.ObjectUploadOptionType{objstore.IfNotExists, objstore.IfMatch, objstore.IfNotMatch}
	}
	return []objstore.ObjectUploadOptionType{}
}

func isDirEmpty(name string) (ok bool, err error) {
	f, err := os.Open(filepath.Clean(name))
	if os.IsNotExist(err) {
		// The directory doesn't exist. We don't consider it an error and we treat it like empty.
		return true, nil
	}
	if err != nil {
		return false, err
	}
	defer errcapture.Do(&err, f.Close, "close dir")

	entries, err := f.ReadDir(-1)
	if err != nil && !os.IsNotExist(err) {
		return false, err
	}
	// Unpublished temporary upload files do not count as directory content: a
	// directory holding only an in-progress upload is presented (and pruned on
	// delete) as empty.
	for _, entry := range entries {
		if !isTmpUploadName(entry.Name()) {
			return false, nil
		}
	}
	return true, nil
}

// Delete removes all data prefixed with the dir.
func (b *Bucket) Delete(ctx context.Context, name string) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	file := filepath.Join(b.rootDir, name)
	for file != b.rootDir {
		if err := os.RemoveAll(file); err != nil {
			return errors.Wrapf(err, "rm %s", file)
		}
		file = filepath.Dir(file)
		empty, err := isDirEmpty(file)
		if err != nil {
			return err
		}
		if !empty {
			break
		}
	}
	return nil
}

// IsObjNotFoundErr returns true if error means that object is not found. Relevant to Get operations.
func (b *Bucket) IsObjNotFoundErr(err error) bool {
	return os.IsNotExist(errors.Cause(err))
}

// IsAccessDeniedErr returns true if access to object is denied.
func (b *Bucket) IsAccessDeniedErr(_ error) bool {
	return false
}

// IsConditionNotMetErr returns true if the given conditions (e.g. the given ETag matches) were not met.
func (b *Bucket) IsConditionNotMetErr(err error) bool {
	return errors.Is(err, errConditionNotMet) || errors.Is(err, fs.ErrExist)
}

func (b *Bucket) Close() error { return nil }

// Name returns the bucket name.
func (b *Bucket) Name() string {
	return fmt.Sprintf("fs: %s", b.rootDir)
}
