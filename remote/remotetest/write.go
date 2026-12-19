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

	"github.com/rowpipe/rowpipe/remote"
)

// testWrite runs the remote.Writer contract against backends that implement it,
// and is skipped for those that do not.
func testWrite(t *testing.T, newReader NewReader) {
	if _, isWriter := newReader(t, nil, Options{}).(remote.Writer); !isWriter {
		t.Skip("backend does not implement remote.Writer")
	}
	cases := []struct {
		name string
		fn   func(*testing.T, NewReader)
	}{
		{"PutRoundTrip", testPutRoundTrip},
		{"Overwrite", testPutOverwrite},
		{"Delete", testDelete},
		{"FailedPutStoresNothing", testPutFailures},
		{"BadKeys", testWriteBadKeys},
		{"ContextCancel", testWriteContextCancel},
		{"LargeObjectStreams", testPutLargeObject},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.fn(t, newReader) })
	}
}

// store is a backend under test that both reads and writes.
type store interface {
	remote.Reader
	remote.Writer
}

func writable(t *testing.T, newReader NewReader, seeds []Seed) store {
	t.Helper()
	s, isStore := newReader(t, seeds, Options{}).(store)
	if !isStore {
		t.Fatal("Reader stopped implementing remote.Writer")
	}
	return s
}

func put(t *testing.T, ctx context.Context, s store, seed Seed) {
	t.Helper()
	if err := s.Put(ctx, seed.Key, seed.Content(), seed.Size); err != nil {
		t.Fatalf("Put(%q, %d bytes): %v", seed.Key, seed.Size, err)
	}
}

// open returns an object's content and description.
func open(t *testing.T, ctx context.Context, r remote.Reader, key string) (string, remote.Object) {
	t.Helper()
	rc, obj, err := r.Open(ctx, key)
	if err != nil {
		t.Fatalf("Open(%q): %v", key, err)
	}
	return string(readAll(t, rc)), obj
}

func testPutRoundTrip(t *testing.T, newReader NewReader) {
	ctx := testCtx(t)
	s := writable(t, newReader, []Seed{Bytes("seeded.csv", []byte("s"))})
	puts := []Seed{
		Bytes("top.csv", []byte("id,name\n1,ada\n")),
		Bytes("nested/deep/file name+1.csv", []byte("x")),
		Bytes("nested/second.csv", []byte("y")), // into a directory that now exists
		Bytes("sp ace.csv", []byte("z")),
		Bytes("empty.dat", nil),
		Generated("mid/blob.bin", 1<<20+17),
	}
	want := []string{"seeded.csv"}
	for _, p := range puts {
		put(t, ctx, s, p)
		want = append(want, p.Key)
	}
	slices.Sort(want)
	equalKeys(t, "listing after the puts", keysOf(list(t, ctx, s, "", "")), want)
	for _, p := range puts {
		var content bytes.Buffer
		if _, err := io.Copy(&content, p.Content()); err != nil {
			t.Fatal(err)
		}
		got, obj := open(t, ctx, s, p.Key)
		if got != content.String() || obj.Size != p.Size || obj.ETag == "" {
			t.Errorf("Open(%q) = %d bytes, %+v; want the %d bytes put", p.Key, len(got), obj, p.Size)
		}
	}
}

func testPutOverwrite(t *testing.T, newReader NewReader) {
	ctx := testCtx(t)
	s := writable(t, newReader, []Seed{Bytes("d/a.csv", []byte("original"))})
	_, before := open(t, ctx, s, "d/a.csv")
	for _, content := range []string{"a longer replacement", "short"} {
		put(t, ctx, s, Bytes("d/a.csv", []byte(content)))
		got, obj := open(t, ctx, s, "d/a.csv")
		if got != content || obj.Size != int64(len(content)) {
			t.Errorf("after overwrite: content %q, size %d; want %q", got, obj.Size, content)
		}
		if obj.ETag == before.ETag {
			t.Errorf("ETag %q did not change on overwrite", obj.ETag)
		}
		before = obj
	}
	equalKeys(t, "an overwrite adds no object", keysOf(list(t, ctx, s, "", "")), []string{"d/a.csv"})
}

func testDelete(t *testing.T, newReader NewReader) {
	ctx := testCtx(t)
	s := writable(t, newReader, []Seed{
		Bytes("a/b.csv", []byte("b")), Bytes("a/c.csv", []byte("c")), Bytes("top.csv", []byte("t")),
	})
	del := func(key string) {
		t.Helper()
		if err := s.Delete(ctx, key); err != nil {
			t.Errorf("Delete(%q): %v", key, err)
		}
	}
	del("a/b.csv")
	rc, _, err := s.Open(ctx, "a/b.csv")
	if rc != nil {
		rc.Close()
	}
	if !errors.Is(err, remote.ErrNotFound) {
		t.Errorf("Open of a deleted key: error %v, want ErrNotFound", err)
	}
	equalKeys(t, "listing after a delete", keysOf(list(t, ctx, s, "", "")), []string{"a/c.csv", "top.csv"})

	// Keys that name no object: deleting them succeeds and removes nothing.
	for _, key := range []string{"a/b.csv", "missing.csv", "no/such/dir.csv", "a", "top.csv/below", "top.cs"} {
		del(key)
	}
	equalKeys(t, "deleting absent keys removes nothing", keysOf(list(t, ctx, s, "", "")), []string{"a/c.csv", "top.csv"})

	del("a/c.csv")
	del("top.csv")
	if got := list(t, ctx, s, "", ""); len(got) != 0 {
		t.Errorf("listing after deleting everything yielded %q", keysOf(got))
	}
}

// failingReader yields data and then err.
type failingReader struct {
	data io.Reader
	err  error
}

func (f failingReader) Read(p []byte) (int, error) {
	n, err := f.data.Read(p)
	if errors.Is(err, io.EOF) {
		err = f.err
	}
	return n, err
}

var errSource = errors.New("remotetest: source failed")

func testPutFailures(t *testing.T, newReader NewReader) {
	ctx := testCtx(t)
	s := writable(t, newReader, []Seed{Bytes("keep.csv", []byte("old content"))})
	text := func(n int) io.Reader { return strings.NewReader(strings.Repeat("n", n)) }
	big := func(n int64) io.Reader { return Generated("failing", n).Content() }
	cases := []struct {
		name string
		body func() io.Reader
		size int64
		is   error // when set, the error Put must wrap
	}{
		{"short", func() io.Reader { return text(3) }, 10, nil},
		{"long", func() io.Reader { return text(11) }, 10, nil},
		{"short by megabytes", func() io.Reader { return big(2 << 20) }, 3 << 20, nil},
		{"long by one after megabytes", func() io.Reader { return big(2<<20 + 1) }, 2 << 20, nil},
		{"not empty", func() io.Reader { return text(1) }, 0, nil},
		{"negative size", func() io.Reader { return text(1) }, -1, nil},
		{"source error", func() io.Reader { return failingReader{text(5), errSource} }, 10, errSource},
		{"source error after megabytes", func() io.Reader { return failingReader{big(2 << 20), errSource} }, 3 << 20, errSource},
		{"source error at the last byte", func() io.Reader { return failingReader{text(10), errSource} }, 10, errSource},
		{"source error wrapping EOF", func() io.Reader {
			return failingReader{big(1 << 20), fmt.Errorf("connection lost: %w", io.EOF)}
		}, 2 << 20, nil},
	}
	for _, c := range cases {
		for _, key := range []string{"keep.csv", "new/never.csv"} {
			err := s.Put(ctx, key, c.body(), c.size)
			if err == nil {
				t.Errorf("%s: Put(%q) succeeded, want an error", c.name, key)
			} else if c.is != nil && !errors.Is(err, c.is) {
				t.Errorf("%s: Put(%q) error = %v, want it to wrap %v", c.name, key, err, c.is)
			}
		}
		equalKeys(t, c.name+": a failed Put adds no object", keysOf(list(t, ctx, s, "", "")), []string{"keep.csv"})
		if got, _ := open(t, ctx, s, "keep.csv"); got != "old content" {
			t.Fatalf("%s: a failed Put changed the existing object to %d bytes", c.name, len(got))
		}
	}
}

func testWriteBadKeys(t *testing.T, newReader NewReader) {
	ctx := testCtx(t)
	s := writable(t, newReader, []Seed{Bytes("top.csv", []byte("t"))})
	for _, key := range []string{"", "../top.csv", "a/../top.csv", "./top.csv", "a/\x00b", "top.csv/", "dir/"} {
		if err := s.Put(ctx, key, strings.NewReader("x"), 1); err == nil {
			t.Errorf("Put(%q) succeeded, want the key refused", key)
		}
		if err := s.Delete(ctx, key); err == nil {
			t.Errorf("Delete(%q) succeeded, want the key refused", key)
		}
	}
	equalKeys(t, "refused keys change nothing", keysOf(list(t, ctx, s, "", "")), []string{"top.csv"})
	if got, _ := open(t, ctx, s, "top.csv"); got != "t" {
		t.Errorf("top.csv = %q, want it unchanged", got)
	}
}

// cancellingReader cancels a context once more than after bytes were read.
type cancellingReader struct {
	r      io.Reader
	after  int64
	cancel context.CancelFunc
}

func (c *cancellingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if c.after -= int64(n); c.after < 0 {
		c.cancel()
	}
	return n, err
}

func testWriteContextCancel(t *testing.T, newReader NewReader) {
	root := testCtx(t)
	s := writable(t, newReader, []Seed{Bytes("keep.csv", []byte("old content"))})
	check := func(what string) {
		t.Helper()
		equalKeys(t, what, keysOf(list(t, root, s, "", "")), []string{"keep.csv"})
		if got, _ := open(t, root, s, "keep.csv"); got != "old content" {
			t.Errorf("%s: the existing object changed", what)
		}
	}

	ctx, cancel := context.WithCancel(root)
	cancel()
	if err := s.Put(ctx, "keep.csv", strings.NewReader("new"), 3); !errors.Is(err, context.Canceled) {
		t.Errorf("Put on a cancelled context: error %v, want context.Canceled", err)
	}
	if err := s.Delete(ctx, "keep.csv"); !errors.Is(err, context.Canceled) {
		t.Errorf("Delete on a cancelled context: error %v, want context.Canceled", err)
	}
	check("after writes on a cancelled context")

	ctx, cancel = context.WithCancel(root)
	defer cancel()
	const size = 8 << 20
	body := &cancellingReader{r: Generated("cancel", size).Content(), after: 1 << 20, cancel: cancel}
	if err := s.Put(ctx, "keep.csv", body, size); !errors.Is(err, context.Canceled) {
		t.Errorf("Put cancelled mid-upload: error %v, want context.Canceled", err)
	}
	check("after a Put cancelled mid-upload")
}

// heapSampler tracks the peak heap while a body is read.
type heapSampler struct {
	r           io.Reader
	since, peak uint64
}

func (h *heapSampler) Read(p []byte) (int, error) {
	n, err := h.r.Read(p)
	if h.since += uint64(n); h.since >= 1<<20 {
		h.since = 0
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		h.peak = max(h.peak, m.HeapAlloc)
	}
	return n, err
}

func testPutLargeObject(t *testing.T, newReader NewReader) {
	if testing.Short() {
		t.Skip("large-object streaming test skipped in -short mode")
	}
	const size = 64 << 20
	const budget = size / 4
	ctx := testCtx(t)
	s := writable(t, newReader, nil)
	big := Generated("big/large.bin", size)

	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)
	body := &heapSampler{r: big.Content()}
	if err := s.Put(ctx, big.Key, body, size); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if grew := int64(body.peak) - int64(base.HeapAlloc); grew > budget {
		t.Errorf("heap grew by %d MiB while storing a %d MiB object; the body must not be buffered",
			grew>>20, int64(size)>>20)
	}

	want, got := sha256.New(), sha256.New()
	if _, err := io.Copy(want, big.Content()); err != nil {
		t.Fatal(err)
	}
	rc, obj, err := s.Open(ctx, big.Key)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer rc.Close()
	if _, err := io.Copy(got, rc); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if obj.Size != size || !bytes.Equal(got.Sum(nil), want.Sum(nil)) {
		t.Errorf("stored object differs: size %d (want %d), content hash match = %v",
			obj.Size, int64(size), bytes.Equal(got.Sum(nil), want.Sum(nil)))
	}
}
