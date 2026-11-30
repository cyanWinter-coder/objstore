// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package s3

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/minio/minio-go/v7"
	pkgerrors "github.com/pkg/errors"
)

// abortTimeout bounds the best-effort abort request when the caller's context
// is already done: aborting must not use the canceled context, otherwise the
// request fails immediately and the multipart upload is never cleaned up.
const abortTimeout = 30 * time.Second

// maxMultipartObjectSize mirrors minio-go's maximum size of a single
// (multipart) object, 5 TiB.
const maxMultipartObjectSize = 5 * 1024 * 1024 * 1024 * 1024

// uploadObject uploads the reader's contents. Objects larger than the
// configured part size are uploaded through an explicitly managed multipart
// upload (see uploadMultipart), everything else goes through a single PUT.
//
// The explicit multipart flow exists because minio-go's built-in PutObject
// aborts a failed upload using the caller's (potentially already canceled)
// context and silently discards the abort error. A canceled upload would then
// leave its parts behind. Here, every failure path after the multipart upload
// was initiated attempts an abort on a detached context and attaches any abort
// failure to the original error instead of replacing it.
func (b *Bucket) uploadObject(ctx context.Context, name string, r io.Reader, size int64, putOpts minio.PutObjectOptions) (minio.UploadInfo, error) {
	core := &minio.Core{Client: b.client}

	// Mirror minio-go's PutObject validation: a single PUT cannot stream an
	// object whose length is unknown.
	if size < 0 && putOpts.DisableMultipart {
		return minio.UploadInfo{}, pkgerrors.New("object size must be provided with disable multipart upload")
	}

	partSize := int64(putOpts.PartSize)
	if partSize == 0 {
		partSize = int64(b.partSize)
	}

	useMultipart := !putOpts.DisableMultipart && (size < 0 || size > partSize)
	if !useMultipart {
		return core.PutObject(ctx, b.name, name, r, size, "", "", putOpts)
	}

	return b.uploadMultipart(ctx, core, name, r, size, putOpts)
}

func (b *Bucket) uploadMultipart(ctx context.Context, core *minio.Core, name string, r io.Reader, size int64, putOpts minio.PutObjectOptions) (info minio.UploadInfo, err error) {
	if size > maxMultipartObjectSize {
		return minio.UploadInfo{}, pkgerrors.Errorf("object size %d exceeds maximum supported size %d", size, maxMultipartObjectSize)
	}

	uploadID, err := core.NewMultipartUpload(ctx, b.name, name, putOpts)
	if err != nil {
		return minio.UploadInfo{}, err
	}

	// Any failure from this point on must abort the initiated upload. The abort
	// runs on a detached context with its own deadline so that a canceled or
	// expired caller context cannot prevent cleanup; its error is joined to the
	// original error rather than masking it.
	defer func() {
		if err == nil {
			return
		}
		if abortErr := b.abortMultipartUpload(core, name, uploadID); abortErr != nil {
			err = errors.Join(err, abortErr)
		}
	}()

	totalPartsCount, partSize, _, err := minio.OptimalPartInfo(size, putOpts.PartSize)
	if err != nil {
		return minio.UploadInfo{}, err
	}
	var parts []minio.CompletePart
	var totalUploaded int64

	// Part numbers start at 1. OptimalPartInfo bounds the count to the S3
	// maximum of 10 000 parts (it is exactly 10 000 for unknown sizes).
	for partNumber := 1; partNumber <= totalPartsCount; partNumber++ {
		// Do not start another part once the caller is no longer interested in
		// the upload. The deferred abort cleans up the parts already sent.
		if err = ctx.Err(); err != nil {
			return minio.UploadInfo{}, err
		}

		// Allocate a fresh buffer per part. The HTTP transport streams the
		// request body from a background writeLoop goroutine, which can still be
		// reading the previous part's bytes when this loop moves on; reusing one
		// buffer would therefore race. Each part buffer becomes garbage once the
		// request completes.
		buf := make([]byte, partSize)
		length, readErr := io.ReadFull(r, buf)
		// A zero-length read after at least one full part means the stream
		// ended exactly on a part boundary.
		if readErr == io.EOF && partNumber > 1 {
			break
		}
		if readErr != nil && readErr != io.EOF && readErr != io.ErrUnexpectedEOF {
			return minio.UploadInfo{}, readErr
		}

		var part minio.ObjectPart
		part, err = b.uploadPart(ctx, core, name, uploadID, partNumber, buf[:length], putOpts)
		if err != nil {
			return minio.UploadInfo{}, pkgerrors.Wrapf(err, "upload part %d", partNumber)
		}

		parts = append(parts, minio.CompletePart{
			PartNumber: part.PartNumber,
			ETag:       part.ETag,
		})
		totalUploaded += int64(length)

		// For unknown sizes EOF (including the shorter final part reported as
		// ErrUnexpectedEOF) terminates the stream of parts.
		if readErr != nil {
			break
		}
	}

	if size >= 0 && totalUploaded != size {
		return minio.UploadInfo{}, fmt.Errorf("uploaded %d bytes but expected %d: %w", totalUploaded, size, io.ErrUnexpectedEOF)
	}

	info, err = core.CompleteMultipartUpload(ctx, b.name, name, uploadID, parts, putOpts)
	if err != nil {
		return minio.UploadInfo{}, err
	}
	return info, nil
}

// uploadPart uploads a single part. The MD5 checksum is computed and sent when
// SendContentMd5 is enabled, matching the previous minio-go behavior. The
// SHA256 payload hash is left to minio-go so the v4 streaming signature keeps
// working over plain HTTP.
func (b *Bucket) uploadPart(ctx context.Context, core *minio.Core, name, uploadID string, partNumber int, data []byte, putOpts minio.PutObjectOptions) (minio.ObjectPart, error) {
	var md5Base64 string
	if putOpts.SendContentMd5 {
		sum := md5.Sum(data)
		md5Base64 = base64.StdEncoding.EncodeToString(sum[:])
	}

	return core.PutObjectPart(ctx, b.name, name, uploadID, partNumber,
		bytes.NewReader(data), int64(len(data)), minio.PutObjectPartOptions{
			Md5Base64: md5Base64,
			SSE:       putOpts.ServerSideEncryption,
		})
}

// abortMultipartUpload deletes the in-progress multipart upload independently
// of the caller context's lifecycle.
func (b *Bucket) abortMultipartUpload(core *minio.Core, name, uploadID string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(context.Background()), abortTimeout)
	defer cancel()

	if err := core.AbortMultipartUpload(ctx, b.name, name, uploadID); err != nil {
		return pkgerrors.Wrapf(err, "abort multipart upload %s", uploadID)
	}
	return nil
}
