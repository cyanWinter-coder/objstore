// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package opentelemetry

import (
	"context"
	"io"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/tracing"
)

// TracingBucket is a wrapper around objstore.Bucket that adds tracing to all operations using OpenTelemetry.
type TracingBucket struct {
	tracer trace.Tracer
	bkt    objstore.Bucket
}

// WrapWithTraces wraps bkt with OpenTelemetry tracing. When tracer is nil, or
// when an outer tracing wrapper already owns the lifecycle span of the logical
// operation, the bucket is called directly: no spans are created and no reader
// wrappers are allocated.
func WrapWithTraces(bkt objstore.Bucket, tracer trace.Tracer) objstore.InstrumentedBucket {
	return TracingBucket{tracer: tracer, bkt: bkt}
}

// TracingKind implements tracing.TracedBucket.
func (t TracingBucket) TracingKind() string { return "opentelemetry" }

// UnwrapBucket returns the wrapped bucket.
func (t TracingBucket) UnwrapBucket() objstore.Bucket { return t.bkt }

func (t TracingBucket) Provider() objstore.ObjProvider { return t.bkt.Provider() }

// begin starts the lifecycle span for a logical operation. It returns a nil
// span when tracing is disabled or when an outer tracing wrapper already owns
// the span for this logical operation. In that case the operation must be
// forwarded directly (and reader wrappers must not be allocated).
func (t TracingBucket) begin(ctx context.Context, operationName string) (context.Context, trace.Span, bool) {
	if t.tracer == nil {
		// Tracing is not configured: keep the fast path free of allocations.
		return ctx, nil, false
	}
	if active := tracing.ActiveLogicalOperation(ctx, t.TracingKind()); active != nil {
		// A tracing wrapper already owns the lifecycle span for this logical
		// operation. Do not create a duplicate span and do not wrap readers.
		// If this is the innermost tracing wrapper, consume the marker before
		// the call reaches the backend.
		if !tracing.HasTracedBucket(t.bkt, t.TracingKind()) {
			active.Consume()
		}
		return ctx, nil, false
	}

	ctx, span := t.tracer.Start(ctx, operationName)
	ctx, op := tracing.WithLogicalOperation(ctx, t.TracingKind())
	if !tracing.HasTracedBucket(t.bkt, t.TracingKind()) {
		// This wrapper is the innermost tracing wrapper, so it must consume the
		// marker before reaching the backend. Operations started from user
		// callbacks use their own context and are traced again.
		op.Consume()
	}
	return ctx, span, true
}

// finish classifies err, records it on the span at most once and ends the span.
// Canceled and short-circuited operations are classified but not reported as
// backend failures.
func finish(span trace.Span, ctx context.Context, err error) {
	if span == nil {
		return
	}
	if class := objstore.ClassifyOperationError(ctx, err); class != objstore.ErrorClassNone {
		span.SetAttributes(attribute.String(tracing.OperationErrorClassKey, class.String()))
		if class == objstore.ErrorClassBackend {
			span.RecordError(err)
		}
	}
	span.End()
}

func (t TracingBucket) Iter(ctx context.Context, dir string, f func(string) error, options ...objstore.IterOption) error {
	ctx, span, traced := t.begin(ctx, "bucket_iter")
	if !traced {
		return t.bkt.Iter(ctx, dir, f, options...)
	}
	span.SetAttributes(attribute.String("dir", dir))

	err := t.bkt.Iter(ctx, dir, f, options...)
	finish(span, ctx, err)
	return err
}

func (t TracingBucket) IterWithAttributes(ctx context.Context, dir string, f func(attrs objstore.IterObjectAttributes) error, options ...objstore.IterOption) error {
	ctx, span, traced := t.begin(ctx, "bucket_iter_with_attrs")
	if !traced {
		return t.bkt.IterWithAttributes(ctx, dir, f, options...)
	}
	span.SetAttributes(attribute.String("dir", dir))

	err := t.bkt.IterWithAttributes(ctx, dir, f, options...)
	finish(span, ctx, err)
	return err
}

// SupportedIterOptions returns a list of supported IterOptions by the underlying provider.
func (t TracingBucket) SupportedIterOptions() []objstore.IterOptionType {
	return t.bkt.SupportedIterOptions()
}

func (t TracingBucket) SupportedObjectUploadOptions() []objstore.ObjectUploadOptionType {
	return t.bkt.SupportedObjectUploadOptions()
}

func (t TracingBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	ctx, span, traced := t.begin(ctx, "bucket_get")
	if !traced {
		return t.bkt.Get(ctx, name)
	}
	span.SetAttributes(attribute.String("name", name))

	r, err := t.bkt.Get(ctx, name)
	if err != nil {
		finish(span, ctx, err)
		return nil, err
	}

	return newTracingReadCloser(r, span), nil
}

func (t TracingBucket) GetRange(ctx context.Context, name string, off, length int64) (io.ReadCloser, error) {
	ctx, span, traced := t.begin(ctx, "bucket_getrange")
	if !traced {
		return t.bkt.GetRange(ctx, name, off, length)
	}
	span.SetAttributes(attribute.String("name", name), attribute.Int64("offset", off), attribute.Int64("length", length))

	r, err := t.bkt.GetRange(ctx, name, off, length)
	if err != nil {
		finish(span, ctx, err)
		return nil, err
	}

	return newTracingReadCloser(r, span), nil
}

func (t TracingBucket) Exists(ctx context.Context, name string) (bool, error) {
	ctx, span, traced := t.begin(ctx, "bucket_exists")
	if !traced {
		return t.bkt.Exists(ctx, name)
	}
	span.SetAttributes(attribute.String("name", name))

	exists, err := t.bkt.Exists(ctx, name)
	finish(span, ctx, err)
	return exists, err
}

func (t TracingBucket) Attributes(ctx context.Context, name string) (objstore.ObjectAttributes, error) {
	ctx, span, traced := t.begin(ctx, "bucket_attributes")
	if !traced {
		return t.bkt.Attributes(ctx, name)
	}
	span.SetAttributes(attribute.String("name", name))

	attrs, err := t.bkt.Attributes(ctx, name)
	finish(span, ctx, err)
	return attrs, err
}

func (t TracingBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	ctx, span, traced := t.begin(ctx, "bucket_upload")
	if !traced {
		return t.bkt.Upload(ctx, name, r, opts...)
	}
	span.SetAttributes(attribute.String("name", name))

	err := t.bkt.Upload(ctx, name, r, opts...)
	finish(span, ctx, err)
	return err
}

func (t TracingBucket) Delete(ctx context.Context, name string) error {
	ctx, span, traced := t.begin(ctx, "bucket_delete")
	if !traced {
		return t.bkt.Delete(ctx, name)
	}
	span.SetAttributes(attribute.String("name", name))

	err := t.bkt.Delete(ctx, name)
	finish(span, ctx, err)
	return err
}

func (t TracingBucket) Name() string {
	return "tracing: " + t.bkt.Name()
}

func (t TracingBucket) Close() error {
	return t.bkt.Close()
}

func (t TracingBucket) IsObjNotFoundErr(err error) bool {
	return t.bkt.IsObjNotFoundErr(err)
}

func (t TracingBucket) IsAccessDeniedErr(err error) bool {
	return t.bkt.IsAccessDeniedErr(err)
}

func (t TracingBucket) IsConditionNotMetErr(err error) bool {
	return t.bkt.IsConditionNotMetErr(err)
}

func (t TracingBucket) WithExpectedErrs(expectedFunc objstore.IsOpFailureExpectedFunc) objstore.Bucket {
	if ib, ok := t.bkt.(objstore.InstrumentedBucket); ok {
		return TracingBucket{tracer: t.tracer, bkt: ib.WithExpectedErrs(expectedFunc)}
	}
	return t
}

func (t TracingBucket) ReaderWithExpectedErrs(expectedFunc objstore.IsOpFailureExpectedFunc) objstore.BucketReader {
	return t.WithExpectedErrs(expectedFunc)
}

type tracingReadCloser struct {
	r io.ReadCloser
	s trace.Span

	objSize    int64
	objSizeErr error

	read int

	errClass    objstore.ErrorClass
	recordedErr bool
}

func newTracingReadCloser(r io.ReadCloser, span trace.Span) io.ReadCloser {
	// Since TryToGetSize can only reliably return size before doing any read calls,
	// we call during "construction" and remember the results.
	objSize, objSizeErr := objstore.TryToGetSize(r)

	return &tracingReadCloser{r: r, s: span, objSize: objSize, objSizeErr: objSizeErr}
}

func (t *tracingReadCloser) ObjectSize() (int64, error) {
	return t.objSize, t.objSizeErr
}

// observe records the classification of a reader error at most once. Errors
// that are not backend failures (cancellation, short-circuit) are classified
// but not reported as span errors.
func (t *tracingReadCloser) observe(err error) {
	if t.s == nil || err == nil || err == io.EOF {
		return
	}
	class := objstore.ClassifyError(err)
	if class == objstore.ErrorClassNone {
		return
	}
	if class > t.errClass {
		t.errClass = class
	}
	if class == objstore.ErrorClassBackend && !t.recordedErr {
		t.s.RecordError(err)
		t.recordedErr = true
	}
}

func (t *tracingReadCloser) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	if n > 0 {
		t.read += n
	}
	t.observe(err)
	return n, err
}

func (t *tracingReadCloser) Close() error {
	err := t.r.Close()
	if t.s != nil {
		t.observe(err)
		t.s.SetAttributes(attribute.Int64("read", int64(t.read)))
		if err != nil && t.errClass == objstore.ErrorClassBackend {
			t.s.SetAttributes(attribute.String("close_err", err.Error()))
		}
		if t.errClass != objstore.ErrorClassNone {
			t.s.SetAttributes(attribute.String(tracing.OperationErrorClassKey, t.errClass.String()))
		}
		t.s.End()
		t.s = nil
	}
	return err
}
