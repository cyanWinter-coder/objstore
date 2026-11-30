// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package objstore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"go.uber.org/atomic"

	"github.com/thanos-io/objstore/errutil"
)

func TestClassifyError(t *testing.T) {
	backendErr := errors.New("backend exploded")

	for name, tc := range map[string]struct {
		err      error
		expected ErrorClass
	}{
		"nil":                  {err: nil, expected: ErrorClassNone},
		"backend":              {err: backendErr, expected: ErrorClassBackend},
		"canceled":             {err: context.Canceled, expected: ErrorClassCanceled},
		"wrapped canceled":     {err: MarkShortCircuit(context.Canceled), expected: ErrorClassShortCircuit},
		"deadline":             {err: context.DeadlineExceeded, expected: ErrorClassCanceled},
		"option unsupported":   {err: ErrOptionNotSupported, expected: ErrorClassShortCircuit},
		"upload unsupported":   {err: ErrUploadOptionNotSupported, expected: ErrorClassShortCircuit},
		"short-circuit marker": {err: MarkShortCircuit(backendErr), expected: ErrorClassShortCircuit},
	} {
		t.Run(name, func(t *testing.T) {
			testutil.Equals(t, tc.expected, ClassifyError(tc.err))
		})
	}

	// Marking an error as short-circuit keeps the original cause discoverable.
	marked := MarkShortCircuit(backendErr)
	testutil.Assert(t, IsShortCircuit(marked))
	testutil.Assert(t, errors.Is(marked, backendErr))
	testutil.Assert(t, !IsCanceled(errors.Join(ErrShortCircuit, backendErr)))
}

func TestClassifyOperationError(t *testing.T) {
	backendErr := errors.New("backend exploded")

	// A backend error that raced with cancellation is a canceled operation, not
	// a backend failure.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	testutil.Equals(t, ErrorClassCanceled, ClassifyOperationError(ctx, backendErr))

	// A short-circuit error stays a short-circuit even when the context is
	// already canceled.
	testutil.Equals(t, ErrorClassShortCircuit, ClassifyOperationError(ctx, ErrOptionNotSupported))

	// Without cancellation the backend error keeps its class.
	testutil.Equals(t, ErrorClassBackend, ClassifyOperationError(context.Background(), backendErr))
}

func TestMetricBucket_ClassifiesFailuresConsistently(t *testing.T) {
	backendErr := errors.New("backend exploded")
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	for name, tc := range map[string]struct {
		ctx            context.Context
		err            error
		expected       bool
		expectFailures float64
	}{
		"backend failure is counted": {
			ctx:            context.Background(),
			err:            backendErr,
			expectFailures: 1,
		},
		"short-circuit is not counted": {
			ctx:            context.Background(),
			err:            MarkShortCircuit(ErrOptionNotSupported),
			expectFailures: 0,
		},
		"canceled is not counted": {
			ctx:            canceledCtx,
			err:            context.Canceled,
			expectFailures: 0,
		},
		"backend error racing cancellation is not counted": {
			ctx:            canceledCtx,
			err:            backendErr,
			expectFailures: 0,
		},
		"expected error is not counted": {
			ctx:            context.Background(),
			err:            backendErr,
			expected:       true,
			expectFailures: 0,
		},
	} {
		t.Run(name, func(t *testing.T) {
			bkt := WrapWithMetrics(&mockExistsBucket{
				Bucket: NewInMemBucket(),
				exists: func(context.Context, string) (bool, error) {
					return false, tc.err
				},
			}, nil, "")
			wrapped := bkt
			if tc.expected {
				wrapped = bkt.WithExpectedErrs(func(error) bool { return true }).(*metricBucket)
			}

			_, err := wrapped.Exists(tc.ctx, "obj")
			testutil.NotOk(t, err)
			testutil.Equals(t, tc.expectFailures, promtest.ToFloat64(bkt.metrics.opsFailures.WithLabelValues(OpExists)))
		})
	}
}

func TestWrapWithMetrics_StackedWrappersCountOnce(t *testing.T) {
	b := &mockBucket{
		Bucket: NewInMemBucket(),
		upload: func(context.Context, string, io.Reader, ...ObjectUploadOption) error {
			return nil
		},
	}
	first := WrapWithMetrics(b, nil, "")
	// Wrapping an already instrumented bucket must not add a second set of
	// counters for the same logical operation.
	second := WrapWithMetrics(first, nil, "")
	testutil.Assert(t, second.metrics == nil)
	testutil.Ok(t, second.Upload(context.Background(), "obj", bytes.NewReader([]byte("x"))))
	testutil.Equals(t, float64(1), promtest.ToFloat64(first.metrics.ops.WithLabelValues(OpUpload)))
	testutil.Equals(t, float64(0), promtest.ToFloat64(first.metrics.opsFailures.WithLabelValues(OpUpload)))

	// Wrapping through a prefix wrapper is detected as well.
	prefixed := WrapWithMetrics(NewPrefixedBucket(first, "prefix"), nil, "")
	testutil.Assert(t, prefixed.metrics == nil)
}

func TestDownloadDir_AggregatesCleanupErrors(t *testing.T) {
	cleanupErrs := []error{errors.New("cannot remove a"), errors.New("cannot remove b")}
	origRemove := removePartialPath
	t.Cleanup(func() { removePartialPath = origRemove })
	removed := 0
	removePartialPath = func(string) error {
		removed++
		if removed > len(cleanupErrs) {
			return nil
		}
		return cleanupErrs[removed-1]
	}

	b := unreliableBucket{
		Bucket:  NewInMemBucket(),
		n:       3,
		current: atomic.NewInt32(0),
	}
	tempDir := t.TempDir()

	testutil.Ok(t, b.Upload(context.Background(), "dir/obj1", bytes.NewBufferString("1")))
	testutil.Ok(t, b.Upload(context.Background(), "dir/obj2", bytes.NewBufferString("2")))
	testutil.Ok(t, b.Upload(context.Background(), "dir/obj3", bytes.NewBufferString("3")))

	err := DownloadDir(context.Background(), log.NewNopLogger(), b, "dir/", "dir/", tempDir)
	testutil.NotOk(t, err)
	// The download failure is still the root cause while every cleanup failure
	// stays discoverable through the aggregate.
	testutil.Assert(t, strings.Contains(err.Error(), "some error message"), "expected root cause in %q", err)
	testutil.Assert(t, errors.Is(err, cleanupErrs[0]), "expected first cleanup error to be discoverable")
	testutil.Assert(t, errors.Is(err, cleanupErrs[1]), "expected second cleanup error to be discoverable")
	testutil.Assert(t, strings.Contains(err.Error(), "3 errors"), "expected aggregated message, got %q", err)
}

func TestJoinCleanup_PreservesRootCauses(t *testing.T) {
	primary := errors.New("primary failure")
	cleanup := errors.New("cleanup failure")

	// No cleanup error: the primary error is returned unchanged.
	testutil.Equals(t, context.Canceled, JoinCleanup(context.Canceled, nil))

	joined := JoinCleanup(primary, cleanup)
	testutil.Assert(t, errors.Is(joined, primary), "expected primary error to stay discoverable")
	testutil.Assert(t, errors.Is(joined, cleanup), "expected cleanup error to be discoverable")
	testutil.Assert(t, errors.Is(JoinCleanup(context.Canceled, cleanup), context.Canceled))
	testutil.Assert(t, strings.Contains(joined.Error(), "2 errors"), "expected aggregated message, got %q", joined)
}

func TestDownloadFile_CleanupFailureKeepsRootCause(t *testing.T) {
	b := NewInMemBucket()
	testutil.Ok(t, b.Upload(context.Background(), "obj", bytes.NewBufferString("x")))

	// A destination directory that does not exist makes os.Create fail; the
	// original error must stay discoverable.
	dst := filepath.Join(t.TempDir(), "missing", "dir", "obj")
	err := DownloadFile(context.Background(), log.NewNopLogger(), b, "obj", dst)
	testutil.NotOk(t, err)
	testutil.Assert(t, strings.Contains(err.Error(), "create file"), "expected create file error, got %q", err)
}

func TestErrutilMultiErrorUnwrapsAllCauses(t *testing.T) {
	first := errors.New("first")
	second := errors.New("second")

	var merr errutil.MultiError
	merr.Add(errutil.NonNilMultiError{first})
	merr.Add(second)
	err := merr.Err()

	testutil.Assert(t, errors.Is(err, first), "expected the first error to be discoverable")
	testutil.Assert(t, errors.Is(err, second), "expected the second error to be discoverable")
	testutil.Assert(t, strings.Contains(err.(errutil.NonNilMultiError).RootCause().Error(), "first"))
}

// mockExistsBucket returns a mocked error from Exists.
type mockExistsBucket struct {
	Bucket
	exists func(ctx context.Context, name string) (bool, error)
}

func (b *mockExistsBucket) Exists(ctx context.Context, name string) (bool, error) {
	return b.exists(ctx, name)
}

func TestClassifyError_Aggregate(t *testing.T) {
	backendErr := errors.New("backend exploded")

	// The primary error determines the class; cleanup failures do not turn a
	// canceled operation into a backend failure.
	testutil.Equals(t, ErrorClassCanceled, ClassifyError(JoinCleanup(context.Canceled, backendErr)))
	testutil.Equals(t, ErrorClassBackend, ClassifyError(JoinCleanup(backendErr, context.Canceled)))
	testutil.Equals(t, ErrorClassShortCircuit, ClassifyError(JoinCleanup(MarkShortCircuit(backendErr), backendErr)))
}
