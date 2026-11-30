// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package objstore

import (
	"context"
	"fmt"
	"io"
	"strings"

	"github.com/pkg/errors"
)

// ErrObjectNameEscapesPrefix is returned by a PrefixedBucket when the supplied
// logical object name (or directory) resolves above the bucket prefix, for
// example ".." or "dir/../../file".
//
// Callers can classify the error with errors.Is.
var ErrObjectNameEscapesPrefix = errors.New("object name escapes bucket prefix")

// PrefixedBucket transparently maps logical object names to keys below a fixed
// prefix, isolating the caller (e.g. a tenant) from the rest of the bucket.
//
// Every operation applies normalizeObjectName to its object or directory
// argument, so logically equivalent spellings such as "dir//file", "/dir/./file"
// and "dir/file/" address exactly the same key on every backend.
type PrefixedBucket struct {
	bkt    Bucket
	prefix string
	// err is set when the configured prefix itself is invalid. All data
	// operations then fail closed with this error instead of falling back to an
	// unprefixed bucket.
	err error
}

// NewPrefixedBucket returns a bucket that maps all object names below prefix.
//
// The prefix is normalized with the same rules as object names. A prefix that
// normalizes to the bucket root ("" or only DirDelim characters) returns bkt
// unchanged. A prefix that resolves above the bucket root returns a bucket
// whose data operations fail with ErrObjectNameEscapesPrefix.
func NewPrefixedBucket(bkt Bucket, prefix string) Bucket {
	normalized, err := normalizeObjectName(prefix)
	if err != nil {
		return &PrefixedBucket{bkt: bkt, err: err}
	}
	if normalized == "" {
		return bkt
	}

	return &PrefixedBucket{bkt: bkt, prefix: normalized}
}

// normalizeObjectName canonicalizes a logical object name:
//
//   - empty segments are dropped, so repeated, leading and trailing DirDelim
//     characters collapse ("a//b/", "/a/b" become "a/b");
//   - "." segments are dropped ("a/./b" becomes "a/b");
//   - ".." removes the preceding segment and returns
//     ErrObjectNameEscapesPrefix when there is none, so a name can never climb
//     out of the bucket prefix;
//   - every other segment is preserved byte for byte. Unicode, case and all
//     other characters keep the backend's native semantics.
//
// The empty name is the logical root and normalizes to "". The function is
// idempotent.
func normalizeObjectName(name string) (string, error) {
	if name == "" {
		return "", nil
	}
	// Fast path: ordinary names are passed through untouched.
	if name != "." && name != ".." && !strings.Contains(name, DirDelim) {
		return name, nil
	}

	parts := strings.Split(name, DirDelim)
	segments := make([]string, 0, len(parts))
	for _, part := range parts {
		switch part {
		case "", ".":
			continue
		case "..":
			if len(segments) == 0 {
				return "", fmt.Errorf("%w: %q", ErrObjectNameEscapesPrefix, name)
			}
			segments = segments[:len(segments)-1]
		default:
			segments = append(segments, part)
		}
	}

	return strings.Join(segments, DirDelim), nil
}

// resolveObjectName returns the underlying key for a logical object name.
//
// The empty name keeps the historical convention of being forwarded to the
// underlying bucket unchanged.
func (p *PrefixedBucket) resolveObjectName(name string) (string, error) {
	if p.err != nil {
		return "", p.err
	}
	normalized, err := normalizeObjectName(name)
	if err != nil {
		return "", err
	}

	return conditionalPrefix(p.prefix, normalized), nil
}

// resolveDirectory returns the underlying directory prefix for a logical
// directory. The logical root is listed as the bucket prefix itself and every
// other directory is terminated with DirDelim so that all backends list exactly
// that directory.
func (p *PrefixedBucket) resolveDirectory(dir string) (string, error) {
	if p.err != nil {
		return "", p.err
	}
	normalized, err := normalizeObjectName(dir)
	if err != nil {
		return "", err
	}
	if normalized == "" {
		return withPrefix(p.prefix, ""), nil
	}

	return withPrefix(p.prefix, normalized) + DirDelim, nil
}

func conditionalPrefix(prefix, name string) string {
	if len(name) > 0 {
		return withPrefix(prefix, name)
	}

	return name
}

func withPrefix(prefix, name string) string {
	return prefix + DirDelim + name
}

func (p *PrefixedBucket) Provider() ObjProvider { return p.bkt.Provider() }

func (p *PrefixedBucket) Close() error {
	return p.bkt.Close()
}

// Iter calls f for each entry in the given directory (not recursive.). The argument to f is the full
// object name including the prefix of the inspected directory.
// Entries are passed to function in sorted order.
func (p *PrefixedBucket) Iter(ctx context.Context, dir string, f func(string) error, options ...IterOption) error {
	pdir, err := p.resolveDirectory(dir)
	if err != nil {
		return err
	}

	return p.bkt.Iter(ctx, pdir, func(s string) error {
		return f(strings.TrimPrefix(s, p.prefix+DirDelim))
	}, options...)
}

func (p *PrefixedBucket) IterWithAttributes(ctx context.Context, dir string, f func(IterObjectAttributes) error, options ...IterOption) error {
	pdir, err := p.resolveDirectory(dir)
	if err != nil {
		return err
	}

	return p.bkt.IterWithAttributes(ctx, pdir, func(attrs IterObjectAttributes) error {
		attrs.Name = strings.TrimPrefix(attrs.Name, p.prefix+DirDelim)
		return f(attrs)
	}, options...)
}

func (p *PrefixedBucket) SupportedIterOptions() []IterOptionType {
	return p.bkt.SupportedIterOptions()
}

func (p *PrefixedBucket) SupportedObjectUploadOptions() []ObjectUploadOptionType {
	return p.bkt.SupportedObjectUploadOptions()
}

// Get returns a reader for the given object name.
func (p *PrefixedBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	name, err := p.resolveObjectName(name)
	if err != nil {
		return nil, err
	}

	return p.bkt.Get(ctx, name)
}

// GetRange returns a new range reader for the given object name and range.
func (p *PrefixedBucket) GetRange(ctx context.Context, name string, off int64, length int64) (io.ReadCloser, error) {
	name, err := p.resolveObjectName(name)
	if err != nil {
		return nil, err
	}

	return p.bkt.GetRange(ctx, name, off, length)
}

// Exists checks if the given object exists in the bucket.
func (p *PrefixedBucket) Exists(ctx context.Context, name string) (bool, error) {
	name, err := p.resolveObjectName(name)
	if err != nil {
		return false, err
	}

	return p.bkt.Exists(ctx, name)
}

// IsObjNotFoundErr returns true if error means that object is not found. Relevant to Get operations.
func (p *PrefixedBucket) IsObjNotFoundErr(err error) bool {
	return p.bkt.IsObjNotFoundErr(err)
}

// IsAccessDeniedErr returns true if access to object is denied.
func (p *PrefixedBucket) IsAccessDeniedErr(err error) bool {
	return p.bkt.IsAccessDeniedErr(err)
}

// IsConditionNotMetErr returns true if err meets is a condition not met error in the underlying provider.
func (p *PrefixedBucket) IsConditionNotMetErr(err error) bool { return p.bkt.IsConditionNotMetErr(err) }

// Attributes returns information about the specified object.
func (p *PrefixedBucket) Attributes(ctx context.Context, name string) (ObjectAttributes, error) {
	name, err := p.resolveObjectName(name)
	if err != nil {
		return ObjectAttributes{}, err
	}

	return p.bkt.Attributes(ctx, name)
}

// Upload the contents of the reader as an object into the bucket.
// Upload should be idempotent.
func (p *PrefixedBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...ObjectUploadOption) error {
	name, err := p.resolveObjectName(name)
	if err != nil {
		return err
	}

	return p.bkt.Upload(ctx, name, r, opts...)
}

// Delete removes the object with the given name.
// If object does not exists in the moment of deletion, Delete should throw error.
func (p *PrefixedBucket) Delete(ctx context.Context, name string) error {
	name, err := p.resolveObjectName(name)
	if err != nil {
		return err
	}

	return p.bkt.Delete(ctx, name)
}

// Name returns the bucket name for the provider.
func (p *PrefixedBucket) Name() string {
	return p.bkt.Name()
}
