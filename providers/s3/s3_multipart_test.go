// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package s3

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"

	"github.com/thanos-io/objstore"
)

// s3MockHandler is a minimal S3 mock recording the multipart and list requests
// a test needs to assert on. Retries are disabled on the client side so request
// counters map 1:1 to logical operations.
type s3MockHandler struct {
	mu sync.Mutex

	// Logical operation counters.
	initiateCalls int
	partNumbers   []int
	completeCalls int
	abortCalls    int
	putCalls      int
	listCalls     int

	// Recorded abort requests are served even after the client's context is
	// canceled, so they carry no request context to inspect.
	abortUploadIDs []string

	// failPartNumber, when > 0, makes the UploadPart request with that part
	// number return a 500.
	failPartNumber int
	// failAbort makes the AbortMultipartUpload request return a 500.
	failAbort bool
	// failInitiate makes the InitiateMultipartUpload request return a 500.
	failInitiate bool

	// listResponses is consumed in order; each entry is the raw XML body of a
	// ListObjectsV2 response. An empty slice yields a single, empty page.
	listResponses []string
}

func (h *s3MockHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/xml")
	q := r.URL.Query()

	switch {
	case q.Has("uploads"):
		h.mu.Lock()
		h.initiateCalls++
		fail := h.failInitiate
		h.mu.Unlock()
		if fail {
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprint(w, `<Error><Code>InternalError</Code><Message>initiate failed</Message></Error>`)
			return
		}
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?>
<InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
    <Bucket>test-bucket</Bucket>
    <Key>large</Key>
    <UploadId>upload-1</UploadId>
</InitiateMultipartUploadResult>`)
	case q.Has("uploadId") && r.Method == http.MethodPut:
		// Track the requested part number; retries (disabled) would otherwise
		// inflate the count.
		var pn int
		fmt.Sscanf(q.Get("partNumber"), "%d", &pn)
		h.mu.Lock()
		h.partNumbers = append(h.partNumbers, pn)
		fail := h.failPartNumber == pn
		h.mu.Unlock()
		if fail {
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprint(w, `<Error><Code>InternalError</Code><Message>part upload failed</Message></Error>`)
			return
		}
		w.Header().Set("ETag", `"etag-part-1"`)
	case q.Has("uploadId") && r.Method == http.MethodPost:
		h.mu.Lock()
		h.completeCalls++
		h.mu.Unlock()
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?>
<CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
    <Location>http://localhost/large</Location>
    <Bucket>test-bucket</Bucket>
    <Key>large</Key>
    <ETag>"completed-etag"</ETag>
</CompleteMultipartUploadResult>`)
	case q.Has("uploadId") && r.Method == http.MethodDelete:
		h.mu.Lock()
		h.abortCalls++
		h.abortUploadIDs = append(h.abortUploadIDs, q.Get("uploadId"))
		fail := h.failAbort
		h.mu.Unlock()
		if fail {
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprint(w, `<Error><Code>InternalError</Code><Message>abort failed</Message></Error>`)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPut:
		// Single-object PUT.
		h.mu.Lock()
		h.putCalls++
		h.mu.Unlock()
		w.Header().Set("ETag", `"single-etag"`)
		w.WriteHeader(http.StatusOK)
	case r.Method == http.MethodGet:
		h.mu.Lock()
		idx := h.listCalls
		h.listCalls++
		body := `<ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated></ListBucketResult>`
		if idx < len(h.listResponses) {
			body = h.listResponses[idx]
		}
		h.mu.Unlock()
		fmt.Fprint(w, body)
	default:
		w.WriteHeader(http.StatusBadRequest)
	}
}

func newMockBucket(t *testing.T, h http.Handler, partSize uint64) *Bucket {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)

	cfg := DefaultConfig
	cfg.Bucket = "test-bucket"
	cfg.Endpoint = srv.Listener.Addr().String()
	cfg.Insecure = true
	cfg.Region = "test"
	cfg.AccessKey = "test"
	cfg.SecretKey = "test"
	cfg.PartSize = partSize
	// minio treats a zero MaxRetries as "use the default", so set it to one
	// explicitly: a single failed attempt must surface immediately and keep
	// request counters deterministic.
	cfg.MaxRetries = 1

	bkt, err := NewBucketWithConfig(log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(t, err)
	return bkt
}

// TestBucket_Upload_MultipartAbortedOnPartFailure verifies that a failed part
// upload aborts the multipart session and surfaces the original upload error.
func TestBucket_Upload_MultipartAbortedOnPartFailure(t *testing.T) {
	h := &s3MockHandler{failPartNumber: 1}
	bkt := newMockBucket(t, h, 5*1024*1024)

	err := bkt.Upload(t.Context(), "large", &noSizerSpamReader{n: 20 * 1024 * 1024})
	testutil.NotOk(t, err)
	testutil.Assert(t, strings.Contains(err.Error(), "upload part 1"), "expected part upload error, got: %v", err)

	h.mu.Lock()
	testutil.Equals(t, 1, h.abortCalls)
	testutil.Equals(t, 0, h.completeCalls)
	testutil.Equals(t, []string{"upload-1"}, h.abortUploadIDs)
	h.mu.Unlock()
}

// TestBucket_Upload_AbortFailureJoinedToOriginalError verifies that a failing
// abort does not replace the original error but is attached to it.
func TestBucket_Upload_AbortFailureJoinedToOriginalError(t *testing.T) {
	h := &s3MockHandler{failPartNumber: 1, failAbort: true}
	bkt := newMockBucket(t, h, 5*1024*1024)

	err := bkt.Upload(t.Context(), "large", &noSizerSpamReader{n: 20 * 1024 * 1024})
	testutil.NotOk(t, err)
	// Both the upload failure and the abort failure must be present.
	testutil.Assert(t, strings.Contains(err.Error(), "upload part 1"), "expected original upload error, got: %v", err)
	testutil.Assert(t, strings.Contains(err.Error(), "abort multipart upload"), "expected abort error to be joined, got: %v", err)
	testutil.Assert(t, strings.Contains(err.Error(), "abort failed"), "expected abort failure detail, got: %v", err)
}

// TestBucket_Upload_CanceledAfterInitiateAbortsAndStopsParts verifies that
// canceling the context after the session started aborts it and prevents
// further part uploads.
func TestBucket_Upload_CanceledAfterInitiateAbortsAndStopsParts(t *testing.T) {
	h := &s3MockHandler{}
	bkt := newMockBucket(t, h, 5*1024*1024)

	ctx, cancel := context.WithCancel(t.Context())
	// A reader that blocks until the context is canceled, so the initiate call
	// completes but no part request is made before cancellation.
	r := &blockingReader{cancel: cancel}
	err := bkt.Upload(ctx, "large", r)
	testutil.NotOk(t, err)
	testutil.Assert(t, strings.Contains(err.Error(), context.Canceled.Error()), "expected context canceled, got: %v", err)

	h.mu.Lock()
	testutil.Equals(t, 0, len(h.partNumbers), "no part should be uploaded after cancellation")
	testutil.Equals(t, 0, h.completeCalls, "no complete should be sent after cancellation")
	testutil.Equals(t, 1, h.abortCalls, "the session must be aborted after cancellation")
	testutil.Equals(t, []string{"upload-1"}, h.abortUploadIDs)
	h.mu.Unlock()
}

// blockingReader blocks its first Read until cancel is invoked, then returns
// the context error wrapped in a reader error. It ensures the multipart
// session is initiated before the upload gives up.
type blockingReader struct {
	cancel context.CancelFunc
	once   sync.Once
}

func (b *blockingReader) Read(p []byte) (int, error) {
	b.once.Do(func() { b.cancel() })
	return 0, context.Canceled
}

// TestBucket_Upload_AbortRunsOnDetachedContext verifies that after the caller
// cancels, the abort still reaches the server: it must run on a context
// detached from the canceled one, otherwise minio would short-circuit the
// request and leave the multipart session behind.
func TestBucket_Upload_AbortRunsOnDetachedContext(t *testing.T) {
	probe := &abortDetachedProbe{}
	srv := httptest.NewServer(probe)
	t.Cleanup(srv.Close)

	cfg := DefaultConfig
	cfg.Bucket = "test-bucket"
	cfg.Endpoint = srv.Listener.Addr().String()
	cfg.Insecure = true
	cfg.Region = "test"
	cfg.AccessKey = "test"
	cfg.SecretKey = "test"
	cfg.PartSize = 5 * 1024 * 1024
	cfg.MaxRetries = 1
	bkt, err := NewBucketWithConfig(log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	err = bkt.Upload(ctx, "large", &blockingReader{cancel: cancel})
	testutil.NotOk(t, err)
	testutil.Assert(t, strings.Contains(err.Error(), context.Canceled.Error()), "got: %v", err)

	probe.mu.Lock()
	happened := probe.abortHappened
	reqCtxErr := probe.abortReqCtxErr
	probe.mu.Unlock()
	testutil.Assert(t, happened, "abort request never reached the server")
	// The request context observed by the server must not be the canceled one.
	testutil.Equals(t, nil, reqCtxErr)
}

// abortDetachedProbe is a mock whose abort endpoint delays briefly so that an
// abort issued on a canceled context would fail before the handler runs.
type abortDetachedProbe struct {
	mu             sync.Mutex
	abortHappened  bool
	abortReqCtxErr error
}

func (p *abortDetachedProbe) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if q.Has("uploads") {
		_, _ = w.Write([]byte(`<?xml version="1.0"?><InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><UploadId>u1</UploadId></InitiateMultipartUploadResult>`))
		return
	}
	if q.Has("uploadId") && r.Method == http.MethodDelete {
		// A small processing delay: a request bound to the already-canceled
		// caller context would never reach this point.
		time.Sleep(50 * time.Millisecond)
		p.mu.Lock()
		p.abortHappened = true
		p.abortReqCtxErr = r.Context().Err()
		p.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
		return
	}
	w.WriteHeader(http.StatusBadRequest)
}

// TestBucket_Upload_CancelBetweenPartsStopsFurtherParts verifies cancellation
// observed between part uploads stops the loop: no complete is sent and the
// session is aborted.
func TestBucket_Upload_CancelBetweenPartsStopsFurtherParts(t *testing.T) {
	h := &s3MockHandler{}
	bkt := newMockBucket(t, h, 5*1024*1024)

	ctx, cancel := context.WithCancel(t.Context())
	// This reader yields one full 5 MiB part then cancels before the next read,
	// so exactly one part can be in flight before cancellation takes effect at
	// the top of the next iteration.
	r := &cancelAfterFirstPartReader{cancel: cancel, partSize: 5 * 1024 * 1024}
	err := bkt.Upload(ctx, "large", r)
	testutil.NotOk(t, err)

	h.mu.Lock()
	testutil.Assert(t, len(h.partNumbers) <= 1, "expected at most one part before cancellation, got %d", len(h.partNumbers))
	testutil.Equals(t, 0, h.completeCalls)
	testutil.Equals(t, 1, h.abortCalls)
	h.mu.Unlock()
}

// cancelAfterFirstPartReader serves one part-sized chunk, then cancels the
// context. Subsequent Reads still return data, so the test proves the loop's
// context check at the top of the next iteration (not a read error) is what
// stops further uploads.
type cancelAfterFirstPartReader struct {
	cancel   context.CancelFunc
	partSize int
	served   int
	canceled bool
}

func (c *cancelAfterFirstPartReader) Read(p []byte) (int, error) {
	if !c.canceled && c.served >= c.partSize {
		c.canceled = true
		c.cancel()
	}
	// Always return a full buffer of data so a read error cannot be the cause
	// of stopping.
	for i := range p {
		p[i] = 'a'
	}
	c.served += len(p)
	return len(p), nil
}

// TestBucket_Upload_InitiateFailureNeedsNoAbort verifies that a failure before
// a session exists is returned without an abort attempt.
func TestBucket_Upload_InitiateFailureNeedsNoAbort(t *testing.T) {
	h := &s3MockHandler{failInitiate: true}
	bkt := newMockBucket(t, h, 5*1024*1024)

	err := bkt.Upload(t.Context(), "large", &noSizerSpamReader{n: 20 * 1024 * 1024})
	testutil.NotOk(t, err)
	h.mu.Lock()
	testutil.Equals(t, 0, h.abortCalls, "no abort without an initiated session")
	testutil.Equals(t, 0, h.completeCalls)
	h.mu.Unlock()
}

// TestBucket_Upload_IfNotExistsHeaderPropagated verifies that conditional
// upload headers set through the upload options reach the multipart initiate
// request, preserving the conditional-upload feature.
func TestBucket_Upload_IfNotExistsHeaderPropagated(t *testing.T) {
	var gotIfNoneMatch string
	h := headerCapturingMock{&s3MockHandler{}, func(r *http.Request) {
		if r.URL.Query().Has("uploads") {
			gotIfNoneMatch = r.Header.Get("If-None-Match")
		}
	}}
	bkt := newMockBucket(t, h, 5*1024*1024)

	testutil.Ok(t, bkt.Upload(t.Context(), "large",
		strings.NewReader(strings.Repeat("a", 12*1024*1024)),
		objstore.WithIfNotExists()))
	testutil.Equals(t, "*", gotIfNoneMatch)
}

// headerCapturingMock wraps an s3MockHandler to inspect request headers.
type headerCapturingMock struct {
	*s3MockHandler
	capture func(*http.Request)
}

func (h headerCapturingMock) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.capture(r)
	h.s3MockHandler.ServeHTTP(w, r)
}

// TestBucket_Upload_DisableMultipartRequiresSize verifies that an unknown-size
// stream cannot be uploaded when multipart is disabled, matching minio-go.
func TestBucket_Upload_DisableMultipartRequiresSize(t *testing.T) {
	h := &s3MockHandler{}
	bkt := newMockBucket(t, h, 5*1024*1024)
	bkt.disableMultipart = true

	err := bkt.Upload(t.Context(), "large", &noSizerSpamReader{n: 1024})
	testutil.NotOk(t, err)
	testutil.Assert(t, strings.Contains(err.Error(), "object size must be provided"), "got: %v", err)

	h.mu.Lock()
	testutil.Equals(t, 0, h.initiateCalls)
	testutil.Equals(t, 0, h.putCalls)
	h.mu.Unlock()
}

// TestBucket_Upload_TruncatedReaderAborts verifies that a reader that ends
// before the declared size aborts the session and returns an error rather than
// completing a short object.
func TestBucket_Upload_TruncatedReaderAborts(t *testing.T) {
	h := &s3MockHandler{}
	bkt := newMockBucket(t, h, 5*1024*1024)

	// Declare 12 MiB via a fixed-size reader but provide far fewer bytes by
	// wrapping a short reader in a LimitedReader-like sizer.
	short := io.LimitReader(strings.NewReader("short"), 5)
	err := bkt.Upload(t.Context(), "large", &sizedReader{r: short, size: 12 * 1024 * 1024})
	testutil.NotOk(t, err)

	h.mu.Lock()
	testutil.Equals(t, 1, h.abortCalls, "the short upload must be aborted")
	testutil.Equals(t, 0, h.completeCalls, "a short upload must not be completed")
	h.mu.Unlock()
}

// sizedReader exposes a fixed size through ObjectSize while returning the
// underlying reader's (shorter) data, simulating a declared size that does not
// match the actual stream length.
type sizedReader struct {
	r    io.Reader
	size int64
}

func (s *sizedReader) Read(p []byte) (int, error) { return s.r.Read(p) }
func (s *sizedReader) ObjectSize() (int64, error) { return s.size, nil }

// TestBucket_Upload_MultipartSuccessCompletesSession verifies the happy path:
// all parts are uploaded, the session is completed (not aborted).
func TestBucket_Upload_MultipartSuccessCompletesSession(t *testing.T) {
	h := &s3MockHandler{}
	// 5 MiB parts and a 12 MiB known-size stream => 3 parts.
	bkt := newMockBucket(t, h, 5*1024*1024)

	err := bkt.Upload(t.Context(), "large", strings.NewReader(strings.Repeat("a", 12*1024*1024)))
	testutil.Ok(t, err)

	h.mu.Lock()
	testutil.Equals(t, 1, h.initiateCalls)
	testutil.Equals(t, []int{1, 2, 3}, h.partNumbers)
	testutil.Equals(t, 1, h.completeCalls)
	testutil.Equals(t, 0, h.abortCalls)
	h.mu.Unlock()
}

// TestBucket_Upload_SinglePutForSmallObject verifies objects smaller than the
// part size use a single PUT and never initiate a multipart session.
func TestBucket_Upload_SinglePutForSmallObject(t *testing.T) {
	h := &s3MockHandler{}
	bkt := newMockBucket(t, h, 5*1024*1024)

	err := bkt.Upload(t.Context(), "small", strings.NewReader("data"))
	testutil.Ok(t, err)

	h.mu.Lock()
	testutil.Equals(t, 1, h.putCalls)
	testutil.Equals(t, 0, h.initiateCalls, "small objects must not start a multipart session")
	testutil.Equals(t, 0, len(h.partNumbers))
	h.mu.Unlock()
}

// TestBucket_Iter_PaginationErrorReturned verifies that an error on a
// subsequent page is returned rather than the partial first page being treated
// as a complete listing.
func TestBucket_Iter_PaginationErrorReturned(t *testing.T) {
	firstPage := `<ListBucketResult><Name>test-bucket</Name><IsTruncated>true</IsTruncated>
<NextContinuationToken>token-2</NextContinuationToken>
<Contents><Key>obj-1</Key></Contents></ListBucketResult>`
	// The second page echoes a token that does not match the one we sent
	// (token-2), so the cursor continuity check fails.
	secondPage := `<ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated>
<ContinuationToken>wrong-token</ContinuationToken>
<Contents><Key>obj-2</Key></Contents></ListBucketResult>`
	h := &s3MockHandler{listResponses: []string{firstPage, secondPage}}
	bkt := newMockBucket(t, h, 5*1024*1024)

	var keys []string
	err := bkt.Iter(t.Context(), "", func(s string) error {
		keys = append(keys, s)
		return nil
	})
	testutil.NotOk(t, err)
	testutil.Assert(t, strings.Contains(err.Error(), "cursor mismatch"), "unexpected error: %v", err)
	// The first page's object was still delivered before the failure.
	testutil.Equals(t, []string{"obj-1"}, keys)
}

// TestBucket_Iter_DuplicatePagesDeduplicated verifies that an object repeated
// on the next page (the boundary key returned again) is yielded only once.
func TestBucket_Iter_DuplicatePagesDeduplicated(t *testing.T) {
	firstPage := `<ListBucketResult><Name>test-bucket</Name><IsTruncated>true</IsTruncated>
<NextContinuationToken>token-2</NextContinuationToken>
<Contents><Key>obj-1</Key></Contents></ListBucketResult>`
	secondPage := `<ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated>
<ContinuationToken>token-2</ContinuationToken>
<Contents><Key>obj-1</Key></Contents>
<Contents><Key>obj-2</Key></Contents></ListBucketResult>`
	h := &s3MockHandler{listResponses: []string{firstPage, secondPage}}
	bkt := newMockBucket(t, h, 5*1024*1024)

	var keys []string
	testutil.Ok(t, bkt.Iter(t.Context(), "", func(s string) error {
		keys = append(keys, s)
		return nil
	}))
	testutil.Equals(t, []string{"obj-1", "obj-2"}, keys)
}

// TestBucket_Iter_TruncatedWithoutTokenErrors verifies that a truncated page
// without a next continuation token is an error, not an incomplete but
// successful listing.
func TestBucket_Iter_TruncatedWithoutTokenErrors(t *testing.T) {
	badPage := `<ListBucketResult><Name>test-bucket</Name><IsTruncated>true</IsTruncated>
<Contents><Key>obj-1</Key></Contents></ListBucketResult>`
	h := &s3MockHandler{listResponses: []string{badPage}}
	bkt := newMockBucket(t, h, 5*1024*1024)

	err := bkt.Iter(t.Context(), "", func(string) error { return nil })
	testutil.NotOk(t, err)
	testutil.Assert(t, strings.Contains(err.Error(), "continuation token"), "unexpected error: %v", err)
}

// TestBucket_IterV1_PaginationAndDedup verifies the legacy list-objects v1
// marker pagination: the truncated first page is continued with its marker and
// a boundary key repeated on the next page is deduplicated.
func TestBucket_IterV1_PaginationAndDedup(t *testing.T) {
	firstPage := `<ListBucketResult><Name>test-bucket</Name><IsTruncated>true</IsTruncated>
<NextMarker>obj-1</NextMarker>
<Contents><Key>obj-1</Key></Contents></ListBucketResult>`
	secondPage := `<ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated>
<Contents><Key>obj-1</Key></Contents>
<Contents><Key>obj-2</Key></Contents></ListBucketResult>`
	h := &s3MockHandler{listResponses: []string{firstPage, secondPage}}

	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	cfg := DefaultConfig
	cfg.Bucket = "test-bucket"
	cfg.Endpoint = srv.Listener.Addr().String()
	cfg.Insecure = true
	cfg.Region = "test"
	cfg.AccessKey = "test"
	cfg.SecretKey = "test"
	cfg.PartSize = 5 * 1024 * 1024
	cfg.ListObjectsVersion = "v1"
	cfg.MaxRetries = 1
	bkt, err := NewBucketWithConfig(log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(t, err)

	var keys []string
	testutil.Ok(t, bkt.Iter(t.Context(), "", func(s string) error {
		keys = append(keys, s)
		return nil
	}))
	testutil.Equals(t, []string{"obj-1", "obj-2"}, keys)
}

// TestBucket_IterV1_TruncatedWithoutMarkerErrors verifies that a truncated v1
// page without a next marker and no contents is an error rather than a silent
// incomplete listing.
func TestBucket_IterV1_TruncatedWithoutMarkerErrors(t *testing.T) {
	badPage := `<ListBucketResult><Name>test-bucket</Name><IsTruncated>true</IsTruncated></ListBucketResult>`
	h := &s3MockHandler{listResponses: []string{badPage}}

	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	cfg := DefaultConfig
	cfg.Bucket = "test-bucket"
	cfg.Endpoint = srv.Listener.Addr().String()
	cfg.Insecure = true
	cfg.Region = "test"
	cfg.AccessKey = "test"
	cfg.SecretKey = "test"
	cfg.PartSize = 5 * 1024 * 1024
	cfg.ListObjectsVersion = "v1"
	cfg.MaxRetries = 1
	bkt, err := NewBucketWithConfig(log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(t, err)

	err = bkt.Iter(t.Context(), "", func(string) error { return nil })
	testutil.NotOk(t, err)
	testutil.Assert(t, strings.Contains(err.Error(), "next marker"), "unexpected error: %v", err)
}

// TestBucket_IterV1_FallsBackToLastKeyAsMarker verifies that a truncated v1
// page lacking an explicit NextMarker continues with its last object key,
// matching the legacy marker behavior.
func TestBucket_IterV1_FallsBackToLastKeyAsMarker(t *testing.T) {
	firstPage := `<ListBucketResult><Name>test-bucket</Name><IsTruncated>true</IsTruncated>
<Contents><Key>obj-1</Key></Contents></ListBucketResult>`
	secondPage := `<ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated>
<Contents><Key>obj-2</Key></Contents></ListBucketResult>`
	h := &s3MockHandler{listResponses: []string{firstPage, secondPage}}

	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	cfg := DefaultConfig
	cfg.Bucket = "test-bucket"
	cfg.Endpoint = srv.Listener.Addr().String()
	cfg.Insecure = true
	cfg.Region = "test"
	cfg.AccessKey = "test"
	cfg.SecretKey = "test"
	cfg.PartSize = 5 * 1024 * 1024
	cfg.ListObjectsVersion = "v1"
	cfg.MaxRetries = 1
	bkt, err := NewBucketWithConfig(log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(t, err)

	var keys []string
	testutil.Ok(t, bkt.Iter(t.Context(), "", func(s string) error {
		keys = append(keys, s)
		return nil
	}))
	testutil.Equals(t, []string{"obj-1", "obj-2"}, keys)
}

// TestBucket_Iter_DelimitedReturnsPrefixes verifies that a non-recursive
// listing surfaces CommonPrefixes entries alongside objects.
func TestBucket_Iter_DelimitedReturnsPrefixes(t *testing.T) {
	page := `<ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated>
<Contents><Key>root.txt</Key></Contents>
<CommonPrefixes><Prefix>dir/</Prefix></CommonPrefixes></ListBucketResult>`
	h := &s3MockHandler{listResponses: []string{page}}
	bkt := newMockBucket(t, h, 5*1024*1024)

	var keys []string
	testutil.Ok(t, bkt.Iter(t.Context(), "", func(s string) error {
		keys = append(keys, s)
		return nil
	}))
	testutil.Equals(t, []string{"root.txt", "dir/"}, keys)
}

// TestBucket_Iter_FiltersDirectoryAndEmptyKeys verifies the directory itself
// and empty keys are not surfaced, matching the previous channel-based
// behavior.
func TestBucket_Iter_FiltersDirectoryAndEmptyKeys(t *testing.T) {
	page := `<ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated>
<Contents><Key></Key></Contents>
<Contents><Key>prefix/</Key></Contents>
<Contents><Key>prefix/obj</Key></Contents></ListBucketResult>`
	h := &s3MockHandler{listResponses: []string{page}}
	bkt := newMockBucket(t, h, 5*1024*1024)

	var keys []string
	testutil.Ok(t, bkt.Iter(t.Context(), "prefix/", func(s string) error {
		keys = append(keys, s)
		return nil
	}))
	// Empty key and the iterated directory itself are filtered out.
	testutil.Equals(t, []string{"prefix/obj"}, keys)
}

// TestBucket_Iter_AcceptsPageWithoutEchoedToken verifies that an S3-compatible
// server that advances the cursor but does not echo the continuation token is
// still listed correctly, instead of being rejected as a cursor mismatch.
func TestBucket_Iter_AcceptsPageWithoutEchoedToken(t *testing.T) {
	firstPage := `<ListBucketResult><Name>test-bucket</Name><IsTruncated>true</IsTruncated>
<NextContinuationToken>token-2</NextContinuationToken>
<Contents><Key>obj-1</Key></Contents></ListBucketResult>`
	// Second page omits ContinuationToken entirely but still advances the data.
	secondPage := `<ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated>
<Contents><Key>obj-2</Key></Contents></ListBucketResult>`
	h := &s3MockHandler{listResponses: []string{firstPage, secondPage}}
	bkt := newMockBucket(t, h, 5*1024*1024)

	var keys []string
	testutil.Ok(t, bkt.Iter(t.Context(), "", func(s string) error {
		keys = append(keys, s)
		return nil
	}))
	testutil.Equals(t, []string{"obj-1", "obj-2"}, keys)
}

// TestBucket_Iter_ETagTrimmed verifies that quoted ETags returned by S3 are
// exposed without the surrounding quotes through the iter attributes.
func TestBucket_Iter_ETagTrimmed(t *testing.T) {
	page := `<ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated>
<Contents><Key>obj-1</Key><ETag>&quot;quoted-etag&quot;</ETag><Size>42</Size></Contents></ListBucketResult>`
	h := &s3MockHandler{listResponses: []string{page}}
	bkt := newMockBucket(t, h, 5*1024*1024)

	var versions []*objstore.ObjectVersion
	testutil.Ok(t, bkt.IterWithAttributes(t.Context(), "", func(attrs objstore.IterObjectAttributes) error {
		versions = append(versions, attrs.Version())
		return nil
	}, objstore.WithVersion()))
	testutil.Equals(t, 1, len(versions))
	testutil.Assert(t, versions[0] != nil, "expected a version")
	testutil.Equals(t, objstore.ETag, versions[0].Type)
	testutil.Equals(t, "quoted-etag", versions[0].Value)
}

// TestBucket_Iter_CompleteListingReturnsAllObjects verifies a multi-page
// listing with continuous cursors returns every object exactly once.
func TestBucket_Iter_CompleteListingReturnsAllObjects(t *testing.T) {
	firstPage := `<ListBucketResult><Name>test-bucket</Name><IsTruncated>true</IsTruncated>
<NextContinuationToken>token-2</NextContinuationToken>
<Contents><Key>obj-1</Key></Contents>
<Contents><Key>obj-2</Key></Contents></ListBucketResult>`
	secondPage := `<ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated>
<ContinuationToken>token-2</ContinuationToken>
<Contents><Key>obj-3</Key></Contents></ListBucketResult>`
	h := &s3MockHandler{listResponses: []string{firstPage, secondPage}}
	bkt := newMockBucket(t, h, 5*1024*1024)

	var keys []string
	testutil.Ok(t, bkt.Iter(t.Context(), "", func(s string) error {
		keys = append(keys, s)
		return nil
	}))
	testutil.Equals(t, []string{"obj-1", "obj-2", "obj-3"}, keys)
	testutil.Equals(t, 2, h.listCalls)
}

// Ensure the bucket still satisfies the objstore.Bucket contract.
var _ objstore.Bucket = (*Bucket)(nil)
