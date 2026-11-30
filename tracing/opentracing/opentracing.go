// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package opentracing

import (
	"context"
	"io"

	"github.com/opentracing/opentracing-go"

	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/tracing"
)

type contextKey struct{}

var tracerKey = contextKey{}

// Tracer interface to provide GetTraceIDFromSpanContext method.
type Tracer interface {
	GetTraceIDFromSpanContext(ctx opentracing.SpanContext) (string, bool)
}

// ContextWithTracer returns a new `context.Context` that holds a reference to given opentracing.Tracer.
func ContextWithTracer(ctx context.Context, tracer opentracing.Tracer) context.Context {
	return context.WithValue(ctx, tracerKey, tracer)
}

// TracerFromContext extracts opentracing.Tracer from the given context.
func TracerFromContext(ctx context.Context) opentracing.Tracer {
	val := ctx.Value(tracerKey)
	if sp, ok := val.(opentracing.Tracer); ok {
		return sp
	}
	return nil
}

// TracingBucket includes bucket operations in the traces.
type TracingBucket struct {
	bkt objstore.Bucket
}

// WrapWithTraces wraps bkt with tracing. When no tracer is present in the
// context, or when an outer tracing wrapper already owns the lifecycle span of
// the logical operation, the bucket is called directly: no spans are created and
// no reader wrappers are allocated.
func WrapWithTraces(bkt objstore.Bucket) objstore.InstrumentedBucket {
	return TracingBucket{bkt: bkt}
}

// TracingKind implements tracing.TracedBucket.
func (t TracingBucket) TracingKind() string { return "opentracing" }

// UnwrapBucket returns the wrapped bucket.
func (t TracingBucket) UnwrapBucket() objstore.Bucket { return t.bkt }

func (t TracingBucket) Provider() objstore.ObjProvider { return t.bkt.Provider() }

// begin starts the lifecycle span for a logical operation. It returns a nil
// span when tracing is disabled or when an outer tracing wrapper already owns
// the span for this logical operation. In that case the operation must be
// forwarded directly (and reader wrappers must not be allocated).
func (t TracingBucket) begin(ctx context.Context, operationName string) (context.Context, opentracing.Span, bool) {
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
	if TracerFromContext(ctx) == nil {
		// Tracing is not configured: keep the fast path free of allocations.
		return ctx, nil, false
	}

	span, spanCtx := startSpan(ctx, operationName)
	spanCtx, op := tracing.WithLogicalOperation(spanCtx, t.TracingKind())
	if !tracing.HasTracedBucket(t.bkt, t.TracingKind()) {
		// This wrapper is the innermost tracing wrapper, so it must consume
		// the marker before reaching the backend. Operations started from
		// user callbacks use their own context and are traced again.
		op.Consume()
	}
	return spanCtx, span, true
}

// finish classifies err, records it on the span at most once and finishes the
// span. Canceled and short-circuited operations are classified but not reported
// as backend failures.
func finish(span opentracing.Span, ctx context.Context, err error) {
	if span == nil {
		return
	}
	if class := objstore.ClassifyOperationError(ctx, err); class != objstore.ErrorClassNone {
		span.SetTag(tracing.OperationErrorClassKey, class.String())
		if class == objstore.ErrorClassBackend {
			span.SetTag("error", true)
			span.LogKV("err", err)
		}
	}
	span.Finish()
}

func (t TracingBucket) Iter(ctx context.Context, dir string, f func(string) error, options ...objstore.IterOption) error {
	ctx, span, traced := t.begin(ctx, "bucket_iter")
	if !traced {
		return t.bkt.Iter(ctx, dir, f, options...)
	}
	span.LogKV("dir", dir)

	err := t.bkt.Iter(ctx, dir, f, options...)
	finish(span, ctx, err)
	return err
}

func (t TracingBucket) IterWithAttributes(ctx context.Context, dir string, f func(attrs objstore.IterObjectAttributes) error, options ...objstore.IterOption) error {
	ctx, span, traced := t.begin(ctx, "bucket_iter_with_attrs")
	if !traced {
		return t.bkt.IterWithAttributes(ctx, dir, f, options...)
	}
	span.LogKV("dir", dir)

	err := t.bkt.IterWithAttributes(ctx, dir, f, options...)
	finish(span, ctx, err)
	return err
}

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
	span.LogKV("name", name)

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
	span.LogKV("name", name, "offset", off, "length", length)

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
	span.LogKV("name", name)

	exists, err := t.bkt.Exists(ctx, name)
	finish(span, ctx, err)
	return exists, err
}

func (t TracingBucket) Attributes(ctx context.Context, name string) (objstore.ObjectAttributes, error) {
	ctx, span, traced := t.begin(ctx, "bucket_attributes")
	if !traced {
		return t.bkt.Attributes(ctx, name)
	}
	span.LogKV("name", name)

	attrs, err := t.bkt.Attributes(ctx, name)
	finish(span, ctx, err)
	return attrs, err
}

func (t TracingBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	ctx, span, traced := t.begin(ctx, "bucket_upload")
	if !traced {
		return t.bkt.Upload(ctx, name, r, opts...)
	}
	span.LogKV("name", name)

	err := t.bkt.Upload(ctx, name, r, opts...)
	finish(span, ctx, err)
	return err
}

func (t TracingBucket) Delete(ctx context.Context, name string) error {
	ctx, span, traced := t.begin(ctx, "bucket_delete")
	if !traced {
		return t.bkt.Delete(ctx, name)
	}
	span.LogKV("name", name)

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
		return TracingBucket{bkt: ib.WithExpectedErrs(expectedFunc)}
	}
	return t
}

func (t TracingBucket) ReaderWithExpectedErrs(expectedFunc objstore.IsOpFailureExpectedFunc) objstore.BucketReader {
	return t.WithExpectedErrs(expectedFunc)
}

type tracingReadCloser struct {
	r io.ReadCloser
	s opentracing.Span

	objSize    int64
	objSizeErr error

	read int

	errClass    objstore.ErrorClass
	recordedErr bool
}

func newTracingReadCloser(r io.ReadCloser, span opentracing.Span) io.ReadCloser {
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
		t.s.SetTag("error", true)
		t.s.LogKV("err", err)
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
		t.s.LogKV("read", t.read)
		if err != nil && t.errClass == objstore.ErrorClassBackend {
			t.s.LogKV("close err", err)
		}
		if t.errClass != objstore.ErrorClassNone {
			t.s.SetTag(tracing.OperationErrorClassKey, t.errClass.String())
		}
		t.s.Finish()
		t.s = nil
	}
	return err
}

// Aliases to avoid spreading opentracing package to Thanos code.
type Tag = opentracing.Tag
type Tags = opentracing.Tags
type Span = opentracing.Span

// startSpan starts and returns span with `operationName` and hooking as child to a span found within given context if any.
// It uses opentracing.Tracer propagated in context. If no found, it uses noop tracer without notification.
func startSpan(ctx context.Context, operationName string, opts ...opentracing.StartSpanOption) (Span, context.Context) {
	tracer := TracerFromContext(ctx)
	if tracer == nil {
		// No tracing found, return noop span.
		return opentracing.NoopTracer{}.StartSpan(operationName), ctx
	}

	var span Span
	if parentSpan := opentracing.SpanFromContext(ctx); parentSpan != nil {
		opts = append(opts, opentracing.ChildOf(parentSpan.Context()))
	}
	span = tracer.StartSpan(operationName, opts...)
	return span, opentracing.ContextWithSpan(ctx, span)
}
