// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package opentracing

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/efficientgo/core/testutil"
	"github.com/opentracing/opentracing-go/mocktracer"

	"github.com/thanos-io/objstore"
)

// errorBucket returns a configurable error for every operation.
type errorBucket struct {
	objstore.Bucket
	err error
}

func (b *errorBucket) Attributes(context.Context, string) (objstore.ObjectAttributes, error) {
	return objstore.ObjectAttributes{}, b.err
}

func newTracedBucket(t testing.TB, inner objstore.Bucket) (objstore.Bucket, *mocktracer.MockTracer) {
	t.Helper()
	tr := mocktracer.New()
	return WrapWithTraces(inner), tr
}

func TestTracingBucket_OneSpanPerLogicalOperationAcrossWrappers(t *testing.T) {
	inner := WrapWithTraces(objstore.NewInMemBucket())
	// Stack a second tracing wrapper plus a prefix wrapper. A single logical
	// operation must still produce exactly one lifecycle span.
	outer := WrapWithTraces(objstore.NewPrefixedBucket(inner, "prefix"))
	mt := mocktracer.New()
	ctx := ContextWithTracer(context.Background(), mt)

	testutil.Ok(t, outer.Upload(ctx, "obj", bytes.NewReader([]byte("data"))))

	spans := mt.FinishedSpans()
	testutil.Assert(t, len(spans) == 1, "expected exactly one span, got %d", len(spans))
	testutil.Equals(t, "bucket_upload", spans[0].OperationName)
}

func TestTracingBucket_NestedOperationIsTracedAgain(t *testing.T) {
	// An operation started from within an Iter callback is a new logical
	// operation and must get its own span.
	tr := mocktracer.New()
	ctx := ContextWithTracer(context.Background(), tr)

	nested := objstore.NewInMemBucket()
	testutil.Ok(t, nested.Upload(context.Background(), "nested", bytes.NewReader([]byte("data"))))
	bkt := WrapWithTraces(&callbackBucket{
		Bucket: objstore.NewInMemBucket(),
		onIter: func(ctx context.Context) error {
			_, err := WrapWithTraces(nested).Attributes(ctx, "nested")
			return err
		},
	})

	testutil.Ok(t, bkt.Iter(ctx, "", func(string) error { return nil }))

	spans := tr.FinishedSpans()
	testutil.Equals(t, 2, len(spans))
}

func TestTracingBucket_CanceledNotReportedAsBackendError(t *testing.T) {
	tr := mocktracer.New()
	ctx, cancel := context.WithCancel(ContextWithTracer(context.Background(), tr))
	cancel()

	bkt := WrapWithTraces(&errorBucket{Bucket: objstore.NewInMemBucket(), err: context.Canceled})
	_, err := bkt.Attributes(ctx, "obj")
	testutil.Assert(t, errors.Is(err, context.Canceled))

	spans := tr.FinishedSpans()
	testutil.Equals(t, 1, len(spans))
	testutil.Equals(t, "canceled", spanErrorClass(spans[0]))
	testutil.Assert(t, spans[0].Tag("error") != true, "canceled operation must not be reported as an error")
}

func TestTracingBucket_BackendErrorReportedOnce(t *testing.T) {
	tr := mocktracer.New()
	ctx := ContextWithTracer(context.Background(), tr)
	backendErr := errors.New("backend exploded")

	bkt := WrapWithTraces(&errorBucket{Bucket: objstore.NewInMemBucket(), err: backendErr})
	_, err := bkt.Attributes(ctx, "obj")
	testutil.Assert(t, errors.Is(err, backendErr))

	spans := tr.FinishedSpans()
	testutil.Equals(t, 1, len(spans))
	testutil.Equals(t, "backend", spanErrorClass(spans[0]))

	errLogs := 0
	for _, log := range spans[0].Logs() {
		for _, field := range log.Fields {
			if field.Key == "err" {
				errLogs++
			}
		}
	}
	testutil.Equals(t, 1, errLogs)
}

func TestTracingBucket_NoTracerIsZeroOverhead(t *testing.T) {
	// Without a tracer, Get returns the underlying reader unchanged: no span
	// and no wrapper allocation.
	inner := objstore.NewInMemBucket()
	testutil.Ok(t, inner.Upload(context.Background(), "obj", bytes.NewReader([]byte("data"))))

	bkt, _ := newTracedBucket(t, inner)
	rc, err := bkt.Get(context.Background(), "obj")
	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, rc.Close()) }()

	_, isTracing := rc.(*tracingReadCloser)
	testutil.Assert(t, !isTracing, "expected the reader not to be wrapped when tracing is disabled")
}

func spanErrorClass(span *mocktracer.MockSpan) string {
	if v, ok := span.Tag("objstore.operation.error.class").(string); ok {
		return v
	}
	return ""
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

var _ = io.EOF

func TestTracingBucket_NoTracerAllocations(t *testing.T) {
	inner := objstore.NewInMemBucket()
	testutil.Ok(t, inner.Upload(context.Background(), "obj", bytes.NewReader([]byte("data"))))
	bkt := WrapWithTraces(inner)
	ctx := context.Background()

	allocs := testing.AllocsPerRun(100, func() {
		rc, err := bkt.Get(ctx, "obj")
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, rc)
		if err := rc.Close(); err != nil {
			t.Fatal(err)
		}
	})
	// The in-memory bucket itself allocates; the wrapper must add no span and
	// no reader wrapper. Compare against the unwrapped bucket.
	innerAllocs := testing.AllocsPerRun(100, func() {
		rc, err := inner.Get(ctx, "obj")
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, rc)
		if err := rc.Close(); err != nil {
			t.Fatal(err)
		}
	})
	testutil.Assert(t, allocs <= innerAllocs, "expected no extra allocations, wrapper=%v inner=%v", allocs, innerAllocs)
}
