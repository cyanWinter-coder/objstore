// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package s3

import (
	"context"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/pkg/errors"

	"github.com/thanos-io/objstore"
)

// listedObject is one entry of a list-objects page.
type listedObject struct {
	key          string
	etag         string
	size         int64
	lastModified time.Time
}

// listPage fetches one list-objects page using the explicit pagination APIs of
// the S3 client. Unlike the channel-based Client.ListObjects, the caller keeps
// full control over the pagination cursor: a page is only accepted when the
// request succeeds and, for V2, when the server echoes the continuation token
// we sent. Any error or non-continuous cursor is returned as an error so a
// partially listed bucket can never be mistaken for a complete listing.
//
// Note: minio-go's Core list methods run the request on context.Background(),
// so cancellation is observed between pages (in iteratePages) rather than
// interrupting an in-flight page request. The calls are synchronous, so unlike
// the channel-based API they do not leak a listing goroutine.
func (b *Bucket) listPage(prefix, delimiter, cursor string) (objects []listedObject, nextCursor string, isTruncated bool, err error) {
	core := &minio.Core{Client: b.client}

	if b.listObjectsV1 {
		result, lerr := core.ListObjects(b.name, prefix, cursor, delimiter, 0)
		if lerr != nil {
			return nil, "", false, lerr
		}
		if result.IsTruncated {
			// V1 pages are continued with a marker: prefer the explicit
			// NextMarker, fall back to the last returned key.
			nextCursor = result.NextMarker
			if nextCursor == "" && len(result.Contents) > 0 {
				nextCursor = result.Contents[len(result.Contents)-1].Key
			}
			if nextCursor == "" {
				return nil, "", false, errors.New("list objects v1 response is truncated without a next marker")
			}
		}
		for _, obj := range result.Contents {
			objects = append(objects, listedObject{
				key:          obj.Key,
				etag:         trimETag(obj.ETag),
				size:         obj.Size,
				lastModified: obj.LastModified,
			})
		}
		for _, p := range result.CommonPrefixes {
			objects = append(objects, listedObject{key: p.Prefix})
		}
		return objects, nextCursor, result.IsTruncated, nil
	}

	result, lerr := core.ListObjectsV2(b.name, prefix, "", cursor, delimiter, 0)
	if lerr != nil {
		return nil, "", false, lerr
	}
	// When the server echoes the continuation token it must match the one we
	// sent. Some S3-compatible implementations omit the echo entirely, so an
	// empty echoed token is not treated as a mismatch; the dedup and
	// cursor-advance checks below still guard against skipped or repeated
	// objects either way.
	if cursor != "" && result.ContinuationToken != "" && result.ContinuationToken != cursor {
		return nil, "", false, errors.Errorf("list objects v2 cursor mismatch: sent %q, server echoed %q", cursor, result.ContinuationToken)
	}
	if result.IsTruncated {
		if result.NextContinuationToken == "" {
			return nil, "", false, errors.New("list objects v2 response is truncated without a next continuation token")
		}
		nextCursor = result.NextContinuationToken
	}
	for _, obj := range result.Contents {
		objects = append(objects, listedObject{
			key:          obj.Key,
			etag:         trimETag(obj.ETag),
			size:         obj.Size,
			lastModified: obj.LastModified,
		})
	}
	for _, p := range result.CommonPrefixes {
		objects = append(objects, listedObject{key: p.Prefix})
	}
	return objects, nextCursor, result.IsTruncated, nil
}

// iteratePages walks every list-objects page starting at cursor and invokes f
// for each entry. It returns successfully only when every page was fetched
// without an error and the final page was not truncated. Entries repeated
// across pages (some S3 implementations return the boundary object again when
// continuing with a marker or continuation token) are deduplicated by key.
func (b *Bucket) iteratePages(ctx context.Context, prefix, delimiter string, f func(listedObject) error) error {
	seen := make(map[string]struct{})
	cursor := ""
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		objects, nextCursor, isTruncated, err := b.listPage(prefix, delimiter, cursor)
		if err != nil {
			return err
		}

		for _, obj := range objects {
			if _, ok := seen[obj.key]; ok {
				continue
			}
			seen[obj.key] = struct{}{}
			if err := f(obj); err != nil {
				return err
			}
		}

		if !isTruncated {
			return nil
		}
		// A truncated page must advance the cursor; otherwise the next request
		// would fetch the same page forever.
		if nextCursor == "" || nextCursor == cursor {
			return errors.New("list objects response is truncated but the pagination cursor did not advance")
		}
		cursor = nextCursor
	}
}

// iterObject converts a listed object into the public attribute type, applying
// the same filtering as the previous channel-based implementation.
func iterObject(obj listedObject, dir string, appliedOpts objstore.IterParams) (objstore.IterObjectAttributes, bool) {
	// This sometimes happens with empty buckets.
	if obj.key == "" {
		return objstore.IterObjectAttributes{}, false
	}
	// The s3 client can also return the directory itself in the ListObjects call above.
	if obj.key == dir {
		return objstore.IterObjectAttributes{}, false
	}

	attr := objstore.IterObjectAttributes{Name: obj.key}
	if appliedOpts.LastModified {
		attr.SetLastModified(obj.lastModified)
	}
	if appliedOpts.Size && !strings.HasSuffix(obj.key, objstore.DirDelim) {
		attr.SetSize(obj.size)
	}
	if appliedOpts.Version && obj.etag != "" && !strings.HasSuffix(obj.key, objstore.DirDelim) {
		attr.SetVersion(&objstore.ObjectVersion{Type: objstore.ETag, Value: obj.etag})
	}
	return attr, true
}

// trimETag removes the surrounding double quotes S3 adds to ETags.
func trimETag(etag string) string {
	return strings.TrimSuffix(strings.TrimPrefix(etag, `"`), `"`)
}
