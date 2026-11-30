// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package tracing

import (
	"context"

	"github.com/thanos-io/objstore"
)

const (
	// ForceTracingBaggageKey is a request header name that forces tracing sampling.
	ForceTracingBaggageKey = "X-Thanos-Force-Tracing"

	// OperationErrorClassKey is the span attribute / log key that records the
	// classification of a failed bucket operation. Its value is one of the
	// objstore.ErrorClass values ("short_circuit", "canceled" or "backend").
	OperationErrorClassKey = "objstore.operation.error.class"
)

// TracedBucket is implemented by bucket wrappers that create spans for object
// operations. TracingKind identifies the tracing system (for example
// "opentracing" or "opentelemetry") so stacked wrappers of the same system can
// detect each other while wrappers of different systems do not interfere.
type TracedBucket interface {
	objstore.Bucket
	TracingKind() string
}

// HasTracedBucket reports whether bkt or any bucket it wraps with a
// objstore.BucketUnwrapper traces object operations with the given tracing kind.
func HasTracedBucket(bkt objstore.Bucket, kind string) bool {
	const maxDepth = 64
	for i := 0; bkt != nil && i < maxDepth; i++ {
		if traced, ok := bkt.(TracedBucket); ok && traced.TracingKind() == kind {
			return true
		}
		unwrapper, ok := bkt.(objstore.BucketUnwrapper)
		if !ok {
			return false
		}
		bkt = unwrapper.UnwrapBucket()
	}
	return false
}

// logicalOperation marks that a tracing wrapper already owns the lifecycle span
// of the logical operation currently in flight for one tracing system. Stacked
// tracing wrappers of that system use it to avoid creating a duplicate span.
//
// Markers form a per-context chain so wrappers of different tracing systems do
// not see each other, and so operations started from user callbacks (which may
// use their own context) are traced independently again.
type logicalOperation struct {
	kind     string
	consumed bool
	parent   *logicalOperation
}

type logicalOperationKey struct{}

// WithLogicalOperation returns a context carrying an unconsumed marker for kind
// plus the marker itself.
func WithLogicalOperation(ctx context.Context, kind string) (context.Context, *logicalOperation) {
	head, _ := ctx.Value(logicalOperationKey{}).(*logicalOperation)
	op := &logicalOperation{kind: kind, parent: head}
	return context.WithValue(ctx, logicalOperationKey{}, op), op
}

// ActiveLogicalOperation returns the unconsumed marker for kind in ctx, or nil
// when the operation with that tracing kind should be instrumented.
func ActiveLogicalOperation(ctx context.Context, kind string) *logicalOperation {
	for op, _ := ctx.Value(logicalOperationKey{}).(*logicalOperation); op != nil; op = op.parent {
		if op.kind == kind && !op.consumed {
			return op
		}
	}
	return nil
}

// Consume marks the logical operation as instrumented. It must be called by the
// innermost tracing wrapper of a system before invoking the wrapped bucket, so
// that nested operations started by user callbacks are traced again.
func (o *logicalOperation) Consume() {
	if o != nil {
		o.consumed = true
	}
}
