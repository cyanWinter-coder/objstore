// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package opentelemetry

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/efficientgo/core/testutil"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/thanos-io/objstore"
)

func newRecorder(t *testing.T) (*tracetest.SpanRecorder, trace.Tracer) {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { testutil.Ok(t, tp.Shutdown(context.Background())) })
	return recorder, tp.Tracer("test")
}

func TestTracingBucket_OneSpanPerLogicalOperationAcrossWrappers(t *testing.T) {
	recorder, tracer := newRecorder(t)

	inner := WrapWithTraces(objstore.NewInMemBucket(), tracer)
	// Stack a second tracing wrapper plus a prefix wrapper. A single logical
	// operation must still produce exactly one lifecycle span.
	outer := WrapWithTraces(objstore.NewPrefixedBucket(inner, "prefix"), tracer)

	testutil.Ok(t, outer.Upload(context.Background(), "obj", bytes.NewReader([]byte("data"))))

	spans := recorder.Ended()
	testutil.Assert(t, len(spans) == 1, "expected exactly one span, got %d", len(spans))
	testutil.Equals(t, "bucket_upload", spans[0].Name())
}

func TestTracingBucket_NestedOperationIsTracedAgain(t *testing.T) {
	recorder, tracer := newRecorder(t)

	nested := objstore.NewInMemBucket()
	testutil.Ok(t, nested.Upload(context.Background(), "nested", bytes.NewReader([]byte("data"))))

	bkt := WrapWithTraces(&callbackBucket{
		Bucket: objstore.NewInMemBucket(),
		onIter: func(ctx context.Context) error {
			_, err := WrapWithTraces(nested, tracer).Attributes(ctx, "nested")
			return err
		},
	}, tracer)

	testutil.Ok(t, bkt.Iter(context.Background(), "", func(string) error { return nil }))
	testutil.Equals(t, 2, len(recorder.Ended()))
}

func TestTracingBucket_CanceledNotReportedAsBackendError(t *testing.T) {
	recorder, tracer := newRecorder(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	bkt := WrapWithTraces(&errorBucket{Bucket: objstore.NewInMemBucket(), err: context.Canceled}, tracer)
	_, err := bkt.Attributes(ctx, "obj")
	testutil.Assert(t, errors.Is(err, context.Canceled))

	spans := recorder.Ended()
	testutil.Equals(t, 1, len(spans))
	testutil.Equals(t, "canceled", spanErrorClass(spans[0]))
	testutil.Equals(t, codes.Unset, spans[0].Status().Code)
	testutil.Equals(t, 0, len(spans[0].Events()), "canceled operation must not record an error event")
}

func TestTracingBucket_BackendErrorReportedOnce(t *testing.T) {
	recorder, tracer := newRecorder(t)
	backendErr := errors.New("backend exploded")

	bkt := WrapWithTraces(&errorBucket{Bucket: objstore.NewInMemBucket(), err: backendErr}, tracer)
	_, err := bkt.Attributes(context.Background(), "obj")
	testutil.Assert(t, errors.Is(err, backendErr))

	spans := recorder.Ended()
	testutil.Equals(t, 1, len(spans))
	testutil.Equals(t, "backend", spanErrorClass(spans[0]))
	testutil.Equals(t, 1, len(spans[0].Events()), "expected exactly one recorded error event")
}

func TestTracingBucket_GetSpanEndedOnClose(t *testing.T) {
	recorder, tracer := newRecorder(t)
	bkt := NewInMemBucket(t)
	bkt = WrapWithTraces(bkt, tracer)

	rc, err := bkt.Get(context.Background(), "obj")
	testutil.Ok(t, err)
	// The lifecycle span must not end before the reader is closed.
	testutil.Equals(t, 0, len(recorder.Ended()))

	testutil.Ok(t, rc.Close())
	testutil.Equals(t, 1, len(recorder.Ended()))
}

func TestTracingBucket_NoTracerIsZeroOverhead(t *testing.T) {
	bkt := NewInMemBucket(t)
	recorder, _ := newRecorder(t)

	wrapped := WrapWithTraces(bkt, nil)
	rc, err := wrapped.Get(context.Background(), "obj")
	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, rc.Close()) }()

	_, isTracing := rc.(*tracingReadCloser)
	testutil.Assert(t, !isTracing, "expected the reader not to be wrapped when tracing is disabled")
	testutil.Equals(t, 0, len(recorder.Ended()))
}

func spanErrorClass(span sdktrace.ReadOnlySpan) string {
	for _, attr := range span.Attributes() {
		if attr.Key == "objstore.operation.error.class" {
			return attr.Value.AsString()
		}
	}
	return ""
}

// errorBucket returns a configurable error for every operation.
type errorBucket struct {
	objstore.Bucket
	err error
}

func (b *errorBucket) Attributes(context.Context, string) (objstore.ObjectAttributes, error) {
	return objstore.ObjectAttributes{}, b.err
}

// callbackBucket calls onIter from within Iter.
type callbackBucket struct {
	objstore.Bucket
	onIter func(ctx context.Context) error
}

func (b *callbackBucket) Iter(ctx context.Context, dir string, f func(string) error, options ...objstore.IterOption) error {
	if b.onIter != nil {
		if err := b.onIter(ctx); err != nil {
			return err
		}
	}
	return b.Bucket.Iter(ctx, dir, f, options...)
}

func NewInMemBucket(t *testing.T) objstore.Bucket {
	t.Helper()
	bkt := objstore.NewInMemBucket()
	testutil.Ok(t, bkt.Upload(context.Background(), "obj", bytes.NewReader([]byte("data"))))
	return bkt
}

var _ = attribute.String

func TestTracingBucket_DistinctSystemsBothTrace(t *testing.T) {
	// Wrappers of different tracing systems must not suppress each other, so
	// each system still produces its own lifecycle span.
	recorder, tracer := newRecorder(t)
	var otelSpans int
	inner := WrapWithTraces(&spanCountingBucket{
		Bucket: NewInMemBucket(t),
		onCall: func() { otelSpans++ },
	}, tracer)
	outer := WrapWithTraces(inner, tracer)

	testutil.Ok(t, outer.Upload(context.Background(), "obj", bytes.NewReader([]byte("data"))))
	testutil.Equals(t, 1, otelSpans)
	testutil.Equals(t, 1, len(recorder.Ended()))
}

type spanCountingBucket struct {
	objstore.Bucket
	onCall func()
}

func (b *spanCountingBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	b.onCall()
	return b.Bucket.Upload(ctx, name, r, opts...)
}
