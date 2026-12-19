// Package remotetest is the executable contract of remote.Reader. A backend passes
// it by calling Run from its own tests with a constructor that can create objects:
//
//	func TestContract(t *testing.T) {
//	    remotetest.Run(t, func(t *testing.T, seeds []remotetest.Seed, opts remotetest.Options) remote.Reader {
//	        // create the seeds in an isolated area, register cleanup, return a Reader over it
//	    })
//	}
//
// Seeding is the constructor's job because a Reader need not write; the
// local backend writes files, the S3 backend PUTs under a unique key prefix. The
// suite asserts list order, strict startAfter and literal prefix semantics,
// pagination across several pages, Open of present and absent keys, size and ETag
// stability, context cancellation mid-listing, and that a large object streams
// without being buffered. A backend that also implements remote.DirLister is held to
// that contract too (direct children only, name-prefix matching, pagination over
// pages of common prefixes), and one that implements remote.Writer to the put,
// overwrite and delete round-trip, including that a failed or cancelled Put stores
// nothing; one that does not skips those subtests.
package remotetest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rowpipe/rowpipe/remote"
)

// Options carries hints from a test to the backend constructor.
type Options struct {
	// PageSize, when positive, asks a paging backend to list at most this many
	// objects per page so that a few dozen seeds span several pages. A backend
	// without pages ignores it.
	PageSize int
}

// NewReader builds a Reader over exactly the given seeds, each reachable under its
// Key and nothing else visible through the Reader. Every call must be isolated from
// every other (own directory, own key prefix), may be called many times per test run,
// and must remove what it created with t.Cleanup. Failing to build is t.Fatal.
type NewReader func(t *testing.T, seeds []Seed, opts Options) remote.Reader

// Run executes the contract suite against the backend built by newReader.
func Run(t *testing.T, newReader NewReader) {
	t.Helper()
	cases := []struct {
		name string
		fn   func(*testing.T, NewReader)
	}{
		{"ListEmpty", testListEmpty},
		{"ListOrder", testListOrder},
		{"ListPrefix", testListPrefix},
		{"ListStartAfter", testListStartAfter},
		{"ListPagination", testListPagination},
		{"ListEarlyStop", testListEarlyStop},
		{"OpenRoundTrip", testOpenRoundTrip},
		{"OpenNotFound", testOpenNotFound},
		{"Stability", testStability},
		{"ContextCancel", testContextCancel},
		{"ListDir", testListDir},
		{"LargeObjectStreams", testLargeObject},
		{"Write", testWrite},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.fn(t, newReader) })
	}
}

// fixtureKeys are created in this (unsorted) order. They cover the orderings a
// naive directory walk or a path-aware comparison gets wrong: "-" and "." sort
// before "/", which sorts before digits, so "a-b.csv" < "a.csv" < "a/b.csv" <
// "a0.csv"; upper case sorts before lower case; and keys with a space or "+" must
// survive URL encoding on the wire.
var fixtureKeys = []string{
	"z.csv", "a/b.csv", "a.csv", "a-b.csv", "B.csv", "b/c/d.csv",
	"sp ace.csv", "p+lus.csv", "dir with space/x y.csv", "a0.csv",
}

func fixture() []Seed {
	seeds := make([]Seed, len(fixtureKeys))
	for i, k := range fixtureKeys {
		seeds[i] = Bytes(k, []byte("content of "+k))
	}
	return seeds
}

func sortedFixtureKeys() []string {
	return slices.Sorted(slices.Values(fixtureKeys))
}

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	t.Cleanup(cancel)
	return ctx
}

// list drains a listing, failing the test on any error element.
func list(t *testing.T, ctx context.Context, r remote.Reader, prefix, startAfter string) []remote.Object {
	t.Helper()
	var out []remote.Object
	for obj, err := range r.List(ctx, prefix, startAfter) {
		if err != nil {
			t.Fatalf("List(%q, %q): unexpected error after %d objects: %v", prefix, startAfter, len(out), err)
		}
		out = append(out, obj)
	}
	return out
}

func keysOf(objs []remote.Object) []string {
	keys := make([]string, len(objs))
	for i, o := range objs {
		keys[i] = o.Key
	}
	return keys
}

func wantKeys(all []string, prefix, startAfter string) []string {
	var out []string
	for _, k := range all {
		if strings.HasPrefix(k, prefix) && k > startAfter {
			out = append(out, k)
		}
	}
	return out
}

func equalKeys(t *testing.T, what string, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s:\n got  %q\n want %q", what, got, want)
	}
}

func testListEmpty(t *testing.T, newReader NewReader) {
	ctx := testCtx(t)
	r := newReader(t, nil, Options{})
	if got := list(t, ctx, r, "", ""); len(got) != 0 {
		t.Errorf("List on an empty store yielded %q", keysOf(got))
	}
	if got := list(t, ctx, r, "anything/", "zzz"); len(got) != 0 {
		t.Errorf("List with prefix on an empty store yielded %q", keysOf(got))
	}
}

func testListOrder(t *testing.T, newReader NewReader) {
	ctx := testCtx(t)
	seeds := fixture()
	r := newReader(t, seeds, Options{})
	got := list(t, ctx, r, "", "")
	equalKeys(t, "List(\"\", \"\") must yield every key, in byte order", keysOf(got), sortedFixtureKeys())

	size := map[string]int64{}
	for _, s := range seeds {
		size[s.Key] = s.Size
	}
	for _, o := range got {
		if o.Size != size[o.Key] {
			t.Errorf("%q: Size = %d, want %d", o.Key, o.Size, size[o.Key])
		}
		if o.ETag == "" {
			t.Errorf("%q: empty ETag", o.Key)
		}
		if strings.HasPrefix(o.ETag, `"`) || strings.HasSuffix(o.ETag, `"`) {
			t.Errorf("%q: ETag %s carries quotes; the contract says unquoted", o.Key, o.ETag)
		}
		if o.ModTime.IsZero() {
			t.Errorf("%q: zero ModTime", o.Key)
		}
	}
}

func testListPrefix(t *testing.T, newReader NewReader) {
	ctx := testCtx(t)
	r := newReader(t, fixture(), Options{})
	all := sortedFixtureKeys()
	for _, prefix := range []string{
		"",
		"a",          // literal string prefix: a-b.csv, a.csv, a/b.csv, a0.csv
		"a/",         // directory-style prefix
		"a.csv",      // an exact key is a prefix of itself
		"b/c",        // prefix that ends mid-segment
		"B",          // case-sensitive
		"dir with ",  // space
		"p+",         // plus
		"nomatch",    // nothing
		"a/b.csv/",   // longer than any key
		"z.csv-more", // longer than the key it extends
	} {
		want := wantKeys(all, prefix, "")
		equalKeys(t, fmt.Sprintf("List(%q, \"\")", prefix), keysOf(list(t, ctx, r, prefix, "")), want)
	}
	if got := len(wantKeys(all, "a", "")); got != 4 {
		t.Fatalf("fixture changed: prefix \"a\" should cover 4 keys, covers %d", got)
	}
}

func testListStartAfter(t *testing.T, newReader NewReader) {
	ctx := testCtx(t)
	r := newReader(t, fixture(), Options{})
	all := sortedFixtureKeys()
	for _, c := range []struct{ prefix, after string }{
		{"", ""},
		{"", "a-b.csv"}, // an existing key is excluded: strictly after
		{"", "a.csv"},
		{"", "a-"},      // between keys
		{"", "a/"},      // the directory marker sorts before its contents
		{"", "a/b.csv"}, // last key of a directory, next sibling is a0.csv
		{"", "B.csv"},
		{"", "A"},
		{"", "z.csv"},  // the last key: nothing after
		{"", "zzz"},    // beyond the last key
		{"a", "a.csv"}, // within a prefix
		{"a", "0"},     // cursor before the prefix range
		{"a", "b"},     // cursor after the prefix range
		{"a/", ""},
		{"a/", "a/b.csv"},
	} {
		want := wantKeys(all, c.prefix, c.after)
		equalKeys(t, fmt.Sprintf("List(%q, %q)", c.prefix, c.after), keysOf(list(t, ctx, r, c.prefix, c.after)), want)
	}

	// The cursor protocol consumers rely on: take a few, resume after the last key.
	var resumed []string
	cursor := ""
	for {
		n := 0
		for obj, err := range r.List(ctx, "", cursor) {
			if err != nil {
				t.Fatalf("resume List(%q): %v", cursor, err)
			}
			resumed = append(resumed, obj.Key)
			cursor = obj.Key
			if n++; n == 3 {
				break
			}
		}
		if n < 3 {
			break
		}
	}
	equalKeys(t, "keys collected by resuming from the last key, 3 at a time", resumed, all)
}

func pageSeeds(n int) []Seed {
	seeds := make([]Seed, n)
	for i := range n {
		// Reverse creation order so a backend cannot get sorted output by accident.
		k := fmt.Sprintf("page/%03d.csv", n-1-i)
		seeds[i] = Bytes(k, []byte(k))
	}
	return seeds
}

func testListPagination(t *testing.T, newReader NewReader) {
	ctx := testCtx(t)
	const pageSize, n = 4, 23 // six pages, the last partial
	seeds := pageSeeds(n)
	seeds = append(seeds, Bytes("other/x.csv", []byte("x")), Bytes("page.csv", []byte("p")))
	r := newReader(t, seeds, Options{PageSize: pageSize})

	var all []string
	for _, s := range seeds {
		all = append(all, s.Key)
	}
	slices.Sort(all)
	equalKeys(t, "full listing across pages", keysOf(list(t, ctx, r, "", "")), all)
	equalKeys(t, "prefix listing across pages", keysOf(list(t, ctx, r, "page/", "")), wantKeys(all, "page/", ""))
	// A cursor that lands on a page boundary, mid-page, and on the last key.
	for _, after := range []string{"page/003.csv", "page/004.csv", "page/010.csv", "page/022.csv"} {
		equalKeys(t, fmt.Sprintf("listing after %q", after),
			keysOf(list(t, ctx, r, "page/", after)), wantKeys(all, "page/", after))
	}
}

func testListEarlyStop(t *testing.T, newReader NewReader) {
	ctx := testCtx(t)
	r := newReader(t, pageSeeds(12), Options{PageSize: 3})
	// Breaking out must end the iterator cleanly (the runtime panics if it keeps
	// yielding) and must not poison the Reader.
	n := 0
	for _, err := range r.List(ctx, "", "") {
		if err != nil {
			t.Fatal(err)
		}
		if n++; n == 2 {
			break
		}
	}
	if got := len(list(t, ctx, r, "", "")); got != 12 {
		t.Errorf("listing after an abandoned listing yielded %d objects, want 12", got)
	}
}

func readAll(t *testing.T, rc io.ReadCloser) []byte {
	t.Helper()
	defer rc.Close()
	b, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	return b
}

func isSameSecond(a, b time.Time) bool {
	return a.Truncate(time.Second).Equal(b.Truncate(time.Second))
}

func testOpenRoundTrip(t *testing.T, newReader NewReader) {
	ctx := testCtx(t)
	mid := Generated("mid/blob.bin", 1<<20+17)
	seeds := []Seed{
		Bytes("empty.dat", nil),
		Bytes("small.csv", []byte("id,name\n1,ada\n")),
		Bytes("nested/deep/file name+1.csv", []byte("x")),
		mid,
	}
	r := newReader(t, seeds, Options{})
	listed := map[string]remote.Object{}
	for _, o := range list(t, ctx, r, "", "") {
		listed[o.Key] = o
	}
	for _, s := range seeds {
		var want bytes.Buffer
		if _, err := io.Copy(&want, s.Content()); err != nil {
			t.Fatal(err)
		}
		rc, obj, err := r.Open(ctx, s.Key)
		if err != nil {
			t.Fatalf("Open(%q): %v", s.Key, err)
		}
		got := readAll(t, rc)
		if !bytes.Equal(got, want.Bytes()) {
			t.Errorf("Open(%q): body differs from what was seeded (%d bytes, want %d)", s.Key, len(got), want.Len())
		}
		l, ok := listed[s.Key]
		if !ok {
			t.Errorf("%q opened but not listed", s.Key)
			continue
		}
		if obj.Key != s.Key || obj.Size != s.Size || obj.ETag == "" || obj.ModTime.IsZero() {
			t.Errorf("Open(%q) described the object as %+v", s.Key, obj)
		}
		if obj.Key != l.Key || obj.Size != l.Size || obj.ETag != l.ETag || !isSameSecond(obj.ModTime, l.ModTime) {
			t.Errorf("Open(%q) and List disagree:\n open %+v\n list %+v", s.Key, obj, l)
		}
	}
}

func testOpenNotFound(t *testing.T, newReader NewReader) {
	ctx := testCtx(t)
	r := newReader(t, []Seed{Bytes("a/b.csv", []byte("b")), Bytes("top.csv", []byte("t"))}, Options{})
	for _, key := range []string{
		"missing.csv",
		"a",         // a directory / key prefix is not an object
		"a/",        // nor with the slash
		"a/b.csv/x", // below an object
		"a/missing.csv",
		"top.cs", // a prefix of an existing key
		"top.csv/",
	} {
		rc, obj, err := r.Open(ctx, key)
		if rc != nil {
			rc.Close()
		}
		if !errors.Is(err, remote.ErrNotFound) {
			t.Errorf("Open(%q) = (%+v, %v), want ErrNotFound", key, obj, err)
		}
	}
	// A key that could escape its area is refused outright, not reported as absent.
	for _, key := range []string{"", "../top.csv", "a/../top.csv", "./top.csv", "a/./b.csv", "a/\x00b"} {
		rc, _, err := r.Open(ctx, key)
		if rc != nil {
			rc.Close()
		}
		if err == nil || errors.Is(err, remote.ErrNotFound) {
			t.Errorf("Open(%q) error = %v, want a non-ErrNotFound rejection", key, err)
		}
	}
}

func testStability(t *testing.T, newReader NewReader) {
	ctx := testCtx(t)
	seeds := []Seed{
		Bytes("s/one.csv", []byte("1")),
		Bytes("s/two.csv", []byte("22")),
		Bytes("s/three.csv", []byte("333")),
	}
	r := newReader(t, seeds, Options{})
	first := list(t, ctx, r, "", "")
	time.Sleep(1100 * time.Millisecond) // long enough to expose a clock-derived ETag
	second := list(t, ctx, r, "", "")
	if len(first) != len(seeds) || len(second) != len(seeds) {
		t.Fatalf("listed %d then %d objects, want %d", len(first), len(second), len(seeds))
	}
	etags := map[string]string{}
	for i := range first {
		a, b := first[i], second[i]
		if a.Key != b.Key || a.Size != b.Size || a.ETag != b.ETag || !a.ModTime.Equal(b.ModTime) {
			t.Errorf("object changed between two listings with no write:\n first  %+v\n second %+v", a, b)
		}
		if prev, dup := etags[a.ETag]; dup {
			t.Errorf("%q and %q share ETag %q although their sizes differ", prev, a.Key, a.ETag)
		}
		etags[a.ETag] = a.Key

		rc, obj, err := r.Open(ctx, a.Key)
		if err != nil {
			t.Fatalf("Open(%q): %v", a.Key, err)
		}
		rc.Close()
		if obj.ETag != a.ETag || obj.Size != a.Size {
			t.Errorf("Open(%q) reports %+v, listing reported %+v", a.Key, obj, a)
		}
	}
}

func testContextCancel(t *testing.T, newReader NewReader) {
	root := testCtx(t)
	r := newReader(t, pageSeeds(20), Options{PageSize: 5})

	t.Run("AlreadyCancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(root)
		cancel()
		n := 0
		var err error
		for _, e := range r.List(ctx, "", "") {
			n++
			if e != nil {
				err = e
			}
		}
		if n != 1 || !errors.Is(err, context.Canceled) {
			t.Errorf("List on a cancelled context yielded %d elements, error %v; want exactly one, context.Canceled", n, err)
		}
		rc, _, err := r.Open(ctx, "page/000.csv")
		if rc != nil {
			rc.Close()
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Open on a cancelled context: error %v, want context.Canceled", err)
		}
	})

	t.Run("MidStream", func(t *testing.T) {
		ctx, cancel := context.WithCancel(root)
		defer cancel()
		const cancelAfter = 3
		var objects, extra int
		var failure error
		for _, err := range r.List(ctx, "", "") {
			switch {
			case failure != nil:
				extra++
			case err != nil:
				failure = err
			default:
				objects++
				if objects == cancelAfter {
					cancel()
				}
			}
		}
		if objects != cancelAfter {
			t.Errorf("yielded %d objects before the cancellation took effect, want %d", objects, cancelAfter)
		}
		if !errors.Is(failure, context.Canceled) {
			t.Errorf("listing ended with %v, want an error wrapping context.Canceled", failure)
		}
		if extra != 0 {
			t.Errorf("%d elements followed the error; an error must end the iterator", extra)
		}
	})
}

// testLargeObject opens an object far larger than the memory the read may use and
// checks the content arrives intact while the heap stays flat: a backend that
// buffered the body (io.ReadAll under the hood) would grow it by the object's size.
func testLargeObject(t *testing.T, newReader NewReader) {
	if testing.Short() {
		t.Skip("large-object streaming test skipped in -short mode")
	}
	const size = 64 << 20
	const budget = size / 4
	ctx := testCtx(t)
	big := Generated("big/large.bin", size)
	r := newReader(t, []Seed{big}, Options{})

	wantSum := sha256.New()
	if _, err := io.Copy(wantSum, big.Content()); err != nil {
		t.Fatal(err)
	}

	// The baseline precedes Open: a backend that buffers does so inside Open or on
	// the first Read, and either must show up as growth.
	runtime.GC()
	var base, cur runtime.MemStats
	runtime.ReadMemStats(&base)
	rc, obj, err := r.Open(ctx, big.Key)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if obj.Size != size {
		t.Errorf("Size = %d, want %d", obj.Size, int64(size))
	}
	runtime.ReadMemStats(&cur)
	peak := cur.HeapAlloc
	sum := sha256.New()
	buf := make([]byte, 32<<10)
	var read, sinceSample int64
	for {
		n, err := rc.Read(buf)
		sum.Write(buf[:n])
		read += int64(n)
		if sinceSample += int64(n); sinceSample >= 1<<20 {
			sinceSample = 0
			runtime.ReadMemStats(&cur)
			peak = max(peak, cur.HeapAlloc)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			rc.Close()
			t.Fatalf("read after %d bytes: %v", read, err)
		}
	}
	rc.Close()
	if read != size || !bytes.Equal(sum.Sum(nil), wantSum.Sum(nil)) {
		t.Errorf("read %d bytes (want %d), content hash match = %v", read, int64(size), bytes.Equal(sum.Sum(nil), wantSum.Sum(nil)))
	}
	if grew := int64(peak) - int64(base.HeapAlloc); grew > budget {
		t.Errorf("heap grew by %d MiB while streaming a %d MiB object; the body must not be buffered",
			grew>>20, int64(size)>>20)
	}

	// Abandoning a stream early must not block on draining the rest of the object.
	rc, _, err = r.Open(ctx, big.Key)
	if err != nil {
		t.Fatalf("second Open: %v", err)
	}
	if _, err := io.ReadFull(rc, make([]byte, 64<<10)); err != nil {
		t.Fatalf("partial read: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- rc.Close() }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("Close of a partly read body did not return")
	}
}
