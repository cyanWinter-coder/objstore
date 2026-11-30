// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package objstore

import (
	"context"
	"io"
	"sort"
	"strings"
	"testing"

	"github.com/efficientgo/core/testutil"
	"github.com/pkg/errors"
)

func TestPrefixedBucket_Acceptance(t *testing.T) {

	prefixes := []string{
		"/someprefix/anotherprefix/",
		"someprefix/anotherprefix/",
		"someprefix/anotherprefix",
		"someprefix/",
		"someprefix"}

	for _, prefix := range prefixes {
		AcceptanceTest(t, NewPrefixedBucket(NewInMemBucket(), prefix))
		UsesPrefixTest(t, NewInMemBucket(), prefix)
	}
}

func UsesPrefixTest(t *testing.T, bkt Bucket, prefix string) {
	testutil.Ok(t, bkt.Upload(context.Background(), strings.Trim(prefix, "/")+"/file1.jpg", strings.NewReader("test-data1")))

	pBkt := NewPrefixedBucket(bkt, prefix)
	rc1, err := pBkt.Get(context.Background(), "file1.jpg")
	testutil.Ok(t, err)

	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, rc1.Close()) }()
	content, err := io.ReadAll(rc1)
	testutil.Ok(t, err)
	testutil.Equals(t, "test-data1", string(content))

	testutil.Ok(t, pBkt.Upload(context.Background(), "file2.jpg", strings.NewReader("test-data2")))
	rc2, err := bkt.Get(context.Background(), strings.Trim(prefix, "/")+"/file2.jpg")
	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, rc2.Close()) }()
	contentUpload, err := io.ReadAll(rc2)
	testutil.Ok(t, err)
	testutil.Equals(t, "test-data2", string(contentUpload))

	testutil.Ok(t, pBkt.Delete(context.Background(), "file2.jpg"))
	_, err = bkt.Get(context.Background(), strings.Trim(prefix, "/")+"/file2.jpg")
	testutil.NotOk(t, err)
	testutil.Assert(t, pBkt.IsObjNotFoundErr(err), "expected not found error got %s", err)

	rc3, err := pBkt.GetRange(context.Background(), "file1.jpg", 1, 3)
	testutil.Ok(t, err)
	defer func() { testutil.Ok(t, rc3.Close()) }()
	content, err = io.ReadAll(rc3)
	testutil.Ok(t, err)
	testutil.Equals(t, "est", string(content))

	ok, err := pBkt.Exists(context.Background(), "file1.jpg")
	testutil.Ok(t, err)
	testutil.Assert(t, ok, "expected exits")

	attrs, err := pBkt.Attributes(context.Background(), "file1.jpg")
	testutil.Ok(t, err)
	testutil.Assert(t, attrs.Size == 10, "expected size to be equal to 10")

	testutil.Ok(t, bkt.Upload(context.Background(), strings.Trim(prefix, "/")+"/dir/file1.jpg", strings.NewReader("test-data1")))
	seen := []string{}
	testutil.Ok(t, pBkt.Iter(context.Background(), "", func(fn string) error {
		seen = append(seen, fn)
		return nil
	}, WithRecursiveIter()))
	expected := []string{"dir/file1.jpg", "file1.jpg"}
	sort.Strings(expected)
	sort.Strings(seen)
	testutil.Equals(t, expected, seen)

	seen = []string{}
	testutil.Ok(t, pBkt.Iter(context.Background(), "", func(fn string) error {
		seen = append(seen, fn)
		return nil
	}))
	expected = []string{"dir/", "file1.jpg"}
	sort.Strings(expected)
	sort.Strings(seen)
	testutil.Equals(t, expected, seen)
}

func TestNormalizeObjectName(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   string
		want string
		err  bool
	}{
		{name: "empty", in: "", want: ""},
		{name: "plain", in: "file", want: "file"},
		{name: "nested", in: "a/b/c", want: "a/b/c"},
		{name: "leading slash", in: "/a/b", want: "a/b"},
		{name: "trailing slash", in: "a/b/", want: "a/b"},
		{name: "repeated slashes", in: "a//b///c", want: "a/b/c"},
		{name: "only slashes", in: "///", want: ""},
		{name: "dot segment", in: "a/./b", want: "a/b"},
		{name: "dot name", in: ".", want: ""},
		{name: "dotdot", in: "a/../b", want: "b"},
		{name: "dotdot to empty", in: "a/b/..", want: "a"},
		{name: "dotdot at root", in: "..", err: true},
		{name: "dotdot above root", in: "a/../../b", err: true},
		{name: "dotdot slash root", in: "../secret", err: true},
		{name: "leading dotdot", in: "/../secret", err: true},
		{name: "dots are not segments", in: "a/.../b", want: "a/.../b"},
		{name: "unicode", in: "目录/文件.json", want: "目录/文件.json"},
		{name: "case preserved", in: "Dir/File.TXT", want: "Dir/File.TXT"},
		{name: "spaces preserved", in: "a b/c d", want: "a b/c d"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := normalizeObjectName(tc.in)
			if tc.err {
				testutil.NotOk(t, err)
				testutil.Assert(t, errors.Is(err, ErrObjectNameEscapesPrefix), "expected classifiable escape error, got %v", err)
				return
			}
			testutil.Ok(t, err)
			testutil.Equals(t, tc.want, got)

			// Normalization must be idempotent.
			again, err := normalizeObjectName(got)
			testutil.Ok(t, err)
			testutil.Equals(t, got, again)
		})
	}
}

func TestPrefixedBucket_NormalizedNameIsSharedByAllOperations(t *testing.T) {
	ctx := context.Background()
	bkt := NewInMemBucket()
	pBkt := NewPrefixedBucket(bkt, "tenant-a")

	// All spellings below denote the same logical object.
	spelled := []string{
		"dir/obj",
		"/dir/obj",
		"dir//obj",
		"dir/./obj",
		"dir/sub/../obj",
		"dir/obj/",
	}

	content := func(name string) string {
		rc, err := pBkt.Get(ctx, name)
		testutil.Ok(t, err)
		defer func() { testutil.Ok(t, rc.Close()) }()
		b, err := io.ReadAll(rc)
		testutil.Ok(t, err)
		return string(b)
	}

	// Upload through one spelling, read through every other one.
	testutil.Ok(t, pBkt.Upload(ctx, "dir/obj", strings.NewReader("v1")))
	for _, name := range spelled {
		testutil.Equals(t, "v1", content(name), "spelling %q should read the uploaded object", name)

		ok, err := pBkt.Exists(ctx, name)
		testutil.Ok(t, err)
		testutil.Assert(t, ok, "spelling %q should exist", name)

		attrs, err := pBkt.Attributes(ctx, name)
		testutil.Ok(t, err)
		testutil.Equals(t, int64(2), attrs.Size, "spelling %q should address the same object", name)

		rc, err := pBkt.GetRange(ctx, name, 0, 1)
		testutil.Ok(t, err)
		defer func() { testutil.Ok(t, rc.Close()) }()
		b, err := io.ReadAll(rc)
		testutil.Ok(t, err)
		testutil.Equals(t, "v", string(b), "spelling %q should address the same range", name)
	}

	// Exactly one underlying key was written, below the tenant prefix.
	objs := bkt.Objects()
	testutil.Equals(t, []string{"tenant-a/dir/obj"}, sortedKeys(objs))

	// Upload through a non-canonical spelling overwrites the same object.
	testutil.Ok(t, pBkt.Upload(ctx, "dir//sub/../obj", strings.NewReader("v2")))
	testutil.Equals(t, "v2", content("dir/obj"))
	testutil.Equals(t, []string{"tenant-a/dir/obj"}, sortedKeys(bkt.Objects()))

	// Listing from equivalent root directories yields the same entry, and
	// equivalent directory spellings yield the same child.
	for _, dir := range []string{"", "/", "///"} {
		var seen []string
		testutil.Ok(t, pBkt.Iter(ctx, dir, func(fn string) error {
			seen = append(seen, fn)
			return nil
		}))
		testutil.Equals(t, []string{"dir/"}, seen, "listing root %q", dir)
	}
	for _, dir := range []string{"dir", "dir/", "/dir//", "dir/sub/.."} {
		var seen []string
		testutil.Ok(t, pBkt.Iter(ctx, dir, func(fn string) error {
			seen = append(seen, fn)
			return nil
		}))
		testutil.Equals(t, []string{"dir/obj"}, seen, "listing %q", dir)
	}

	var recursive []string
	testutil.Ok(t, pBkt.IterWithAttributes(ctx, "dir/", func(attrs IterObjectAttributes) error {
		recursive = append(recursive, attrs.Name)
		return nil
	}, WithRecursiveIter()))
	testutil.Equals(t, []string{"dir/obj"}, recursive)

	// Delete through a different spelling removes the same object.
	testutil.Ok(t, pBkt.Delete(ctx, "/dir/./obj"))
	ok, err := pBkt.Exists(ctx, "dir/obj")
	testutil.Ok(t, err)
	testutil.Assert(t, !ok, "object should be deleted")
}

func sortedKeys(m map[string][]byte) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func TestPrefixedBucket_EscapeReturnsClassifiableError(t *testing.T) {
	ctx := context.Background()
	bkt := NewInMemBucket()
	testutil.Ok(t, bkt.Upload(ctx, "secret", strings.NewReader("secret")))

	pBkt := NewPrefixedBucket(bkt, "tenant-a")

	for _, name := range []string{"..", "../secret", "a/../../secret", "/../secret"} {
		_, err := pBkt.Get(ctx, name)
		testutil.NotOk(t, err)
		testutil.Assert(t, errors.Is(err, ErrObjectNameEscapesPrefix), "Get(%q): want escape error, got %v", name, err)
		testutil.Assert(t, !pBkt.IsObjNotFoundErr(err), "Get(%q): escape must not be reported as not found", name)

		_, err = pBkt.GetRange(ctx, name, 0, 1)
		testutil.Assert(t, errors.Is(err, ErrObjectNameEscapesPrefix), "GetRange(%q): want escape error, got %v", name, err)

		_, err = pBkt.Exists(ctx, name)
		testutil.Assert(t, errors.Is(err, ErrObjectNameEscapesPrefix), "Exists(%q): want escape error, got %v", name, err)

		_, err = pBkt.Attributes(ctx, name)
		testutil.Assert(t, errors.Is(err, ErrObjectNameEscapesPrefix), "Attributes(%q): want escape error, got %v", name, err)

		err = pBkt.Upload(ctx, name, strings.NewReader("x"))
		testutil.Assert(t, errors.Is(err, ErrObjectNameEscapesPrefix), "Upload(%q): want escape error, got %v", name, err)

		err = pBkt.Delete(ctx, name)
		testutil.Assert(t, errors.Is(err, ErrObjectNameEscapesPrefix), "Delete(%q): want escape error, got %v", name, err)

		err = pBkt.Iter(ctx, name, func(string) error { return nil })
		testutil.Assert(t, errors.Is(err, ErrObjectNameEscapesPrefix), "Iter(%q): want escape error, got %v", name, err)

		err = pBkt.IterWithAttributes(ctx, name, func(IterObjectAttributes) error { return nil })
		testutil.Assert(t, errors.Is(err, ErrObjectNameEscapesPrefix), "IterWithAttributes(%q): want escape error, got %v", name, err)
	}

	// Nothing escaped the tenant prefix.
	testutil.Equals(t, []string{"secret"}, sortedKeys(bkt.Objects()))

	content := func(name string) string {
		rc, err := bkt.Get(ctx, name)
		testutil.Ok(t, err)
		defer func() { testutil.Ok(t, rc.Close()) }()
		b, err := io.ReadAll(rc)
		testutil.Ok(t, err)
		return string(b)
	}
	testutil.Equals(t, "secret", content("secret"))
}

func TestPrefixedBucket_InvalidPrefixFailsClosed(t *testing.T) {
	ctx := context.Background()
	bkt := NewInMemBucket()
	testutil.Ok(t, bkt.Upload(ctx, "data", strings.NewReader("data")))

	pBkt := NewPrefixedBucket(bkt, "tenant/../../other")

	err := pBkt.Upload(ctx, "file", strings.NewReader("x"))
	testutil.Assert(t, errors.Is(err, ErrObjectNameEscapesPrefix), "want escape error, got %v", err)
	_, err = pBkt.Get(ctx, "data")
	testutil.Assert(t, errors.Is(err, ErrObjectNameEscapesPrefix), "want escape error, got %v", err)

	// The underlying bucket was never touched.
	testutil.Equals(t, []string{"data"}, sortedKeys(bkt.Objects()))
}

func TestPrefixedBucket_EmptyNameAndRootPrefix(t *testing.T) {
	ctx := context.Background()

	// Root prefixes (empty, only delimiters) keep returning the bucket unchanged.
	for _, prefix := range []string{"", "/", "///"} {
		inner := NewInMemBucket()
		testutil.Equals(t, Bucket(inner), NewPrefixedBucket(inner, prefix), "prefix %q should be a no-op", prefix)
	}

	// An empty name is still forwarded to the provider unchanged, preserving the
	// existing "empty name is a user error" convention.
	wrapped := NewPrefixedBucket(NewInMemBucket(), "tenant")
	_, err := wrapped.Get(ctx, "")
	testutil.NotOk(t, err)
	testutil.Assert(t, !wrapped.IsObjNotFoundErr(err), "empty name must remain a user error, got %v", err)

	// The logical root still lists the tenant prefix.
	processed := false
	testutil.Ok(t, wrapped.Iter(ctx, "", func(string) error {
		processed = true
		return nil
	}))
	testutil.Assert(t, !processed, "empty tenant should list nothing")
}

func TestPrefixedBucket_PreservesBackendNameSemantics(t *testing.T) {
	ctx := context.Background()
	pBkt := NewPrefixedBucket(NewInMemBucket(), "tenant")

	names := []string{"file.txt", "File.txt", "目录/文件.json", "emoji-😀.bin"}

	for _, name := range names {
		testutil.Ok(t, pBkt.Upload(ctx, name, strings.NewReader(name)))
	}
	for _, name := range names {
		rc, err := pBkt.Get(ctx, name)
		testutil.Ok(t, err)
		defer func() { testutil.Ok(t, rc.Close()) }()
		b, err := io.ReadAll(rc)
		testutil.Ok(t, err)
		testutil.Equals(t, name, string(b), "name %q must map to itself", name)
	}

	var seen []string
	testutil.Ok(t, pBkt.Iter(ctx, "", func(fn string) error {
		seen = append(seen, fn)
		return nil
	}, WithRecursiveIter()))
	sort.Strings(names)
	sort.Strings(seen)
	testutil.Equals(t, names, seen)
}
