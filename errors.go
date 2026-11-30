// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package objstore

import (
	"context"
	"fmt"

	"github.com/pkg/errors"

	"github.com/thanos-io/objstore/errutil"
)

// ErrorClass describes the origin of an error returned by a bucket operation.
// It is used by instrumentation wrappers (metrics and tracing) so that a single
// logical operation is classified consistently no matter how many wrappers it
// passed through.
type ErrorClass int

const (
	// ErrorClassNone means the operation succeeded (or no error was classified).
	ErrorClassNone ErrorClass = iota
	// ErrorClassShortCircuit means a wrapper or the provider rejected the call
	// before it reached the backend (for example invalid options or arguments).
	ErrorClassShortCircuit
	// ErrorClassCanceled means the caller canceled the operation or its
	// deadline expired. It is not a backend failure.
	ErrorClassCanceled
	// ErrorClassBackend means the operation reached the backend and failed there.
	ErrorClassBackend
)

// String implements fmt.Stringer.
func (c ErrorClass) String() string {
	switch c {
	case ErrorClassShortCircuit:
		return "short_circuit"
	case ErrorClassCanceled:
		return "canceled"
	case ErrorClassBackend:
		return "backend"
	default:
		return "none"
	}
}

// ErrShortCircuit marks an error produced by an instrumentation wrapper or a
// validation step before the operation reached the backend.
var ErrShortCircuit = errors.New("bucket operation was short-circuited before reaching the backend")

// MarkShortCircuit marks err as a short-circuit error while keeping the
// original error discoverable through errors.Is and errors.As.
func MarkShortCircuit(err error) error {
	if err == nil || IsShortCircuit(err) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrShortCircuit, err)
}

// ClassifyError classifies err without additional operation context.
//
// An explicit short-circuit marker anywhere in the error tree always wins,
// because it means the operation never reached the backend. For aggregates
// produced by cleanup aggregation the first (primary) error determines the
// class; cleanup failures never turn a canceled or short-circuited operation
// into a backend failure.
func ClassifyError(err error) ErrorClass {
	if err == nil {
		return ErrorClassNone
	}
	if IsShortCircuit(err) {
		return ErrorClassShortCircuit
	}
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		children := multi.Unwrap()
		if len(children) == 0 {
			return ErrorClassBackend
		}
		// The primary error decides the class; cleanup errors never promote a
		// canceled operation to a backend failure.
		return ClassifyError(children[0])
	}
	if IsCanceled(err) {
		return ErrorClassCanceled
	}
	return ErrorClassBackend
}

// IsShortCircuit reports whether err was produced before the operation reached
// the backend, meaning it is not a backend failure.
func IsShortCircuit(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, ErrShortCircuit) ||
		errors.Is(err, ErrOptionNotSupported) ||
		errors.Is(err, ErrUploadOptionNotSupported) ||
		errors.Is(err, ErrUploadOptionInvalid)
}

// IsCanceled reports whether err represents context cancellation or deadline
// expiry. Both are caller-side outcomes and must not be counted as backend
// failures.
func IsCanceled(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// ClassifyOperationError classifies err taking the operation context into
// account. If the context was canceled or its deadline expired, the operation
// is always classified as canceled, even if the backend reported a different
// error while racing with the cancellation. A short-circuit error keeps its
// classification because it never reached the backend.
func ClassifyOperationError(ctx context.Context, err error) ErrorClass {
	class := ClassifyError(err)
	if class != ErrorClassBackend {
		return class
	}
	if ctx != nil && IsCanceled(ctx.Err()) {
		return ErrorClassCanceled
	}
	return ErrorClassBackend
}

// JoinCleanup appends cleanup failures to the primary operation error. Both the
// primary error and every cleanup error remain reachable via errors.Is,
// errors.As and Unwrap, so callers can still inspect the original root cause
// while seeing that cleanup also failed.
//
// It returns nil only when both err and cleanupErr are nil. When cleanupErr is
// nil, err is returned unchanged (no allocation). When err is nil, only the
// cleanup error is returned.
func JoinCleanup(err, cleanupErr error) error {
	if cleanupErr == nil {
		return err
	}
	if err == nil {
		return cleanupErr
	}
	merr := make(errutil.MultiError, 0, 2)
	merr.Add(err)
	merr.Add(cleanupErr)
	return merr.Err()
}
