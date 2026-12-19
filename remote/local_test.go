package remote_test

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/rowpipe/rowpipe/remote"
	"github.com/rowpipe/rowpipe/remote/remotetest"
)

func writeFile(t *testing.T, root, key, content string) {
	t.Helper()
	p := filepath.Join(root, filepath.FromSlash(key))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func newLocal(t *testing.T, root string) *remote.Local {
	t.Helper()
	l, err := remote.NewLocal(root)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestLocalContract(t *testing.T) {
	remotetest.Run(t, func(t *testing.T, seeds []remotetest.Seed, _ remotetest.Options) remote.Reader {
		root := t.TempDir()
		for _, s := range seeds {
			p := filepath.Join(root, filepath.FromSlash(s.Key))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			f, err := os.Create(p)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.Copy(f, s.Content()); err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
		}
		return newLocal(t, root)
	})
}

func keysOf(t *testing.T, r remote.Reader, prefix, after string) []string {
	t.Helper()
	var keys []string
	for o, err := range r.List(context.Background(), prefix, after) {
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		keys = append(keys, o.Key)
	}
	return keys
}

func TestLocalSkipsWhatIsNotARegularFile(t *testing.T) {
	root := t.TempDir()
	writeFile(t, root, "keep.csv", "x")
	writeFile(t, root, "sub/keep.csv", "y")
	if err := os.MkdirAll(filepath.Join(root, "emptydir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "dir.csv"), 0o755); err != nil { // a directory with a file-like name
		t.Fatal(err)
	}
	outside := t.TempDir()
	writeFile(t, outside, "secret.csv", "s")
	if err := os.Symlink(filepath.Join(outside, "secret.csv"), filepath.Join(root, "escape.csv")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "escapedir")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("keep.csv", filepath.Join(root, "link.csv")); err != nil { // stays inside the root
		t.Fatal(err)
	}
	if err := os.Symlink("sub", filepath.Join(root, "subdirlink")); err != nil { // directory links are not followed
		t.Fatal(err)
	}
	if err := os.Symlink("nowhere", filepath.Join(root, "dangling.csv")); err != nil {
		t.Fatal(err)
	}
	l := newLocal(t, root)

	got := keysOf(t, l, "", "")
	want := []string{"keep.csv", "link.csv", "sub/keep.csv"}
	if !slices.Equal(got, want) {
		t.Errorf("List = %q, want %q", got, want)
	}
	for _, key := range []string{"escape.csv", "escapedir/secret.csv"} {
		if rc, _, err := l.Open(context.Background(), key); err == nil {
			rc.Close()
			t.Errorf("Open(%q) followed a symlink out of the root", key)
		}
	}
	if rc, _, err := l.Open(context.Background(), "link.csv"); err != nil {
		t.Errorf("Open of a symlink to a file inside the root: %v", err)
	} else {
		rc.Close()
	}
	for _, key := range []string{"dir.csv", "emptydir", "sub"} {
		if _, _, err := l.Open(context.Background(), key); !errors.Is(err, remote.ErrNotFound) {
			t.Errorf("Open(%q) of a directory = %v, want ErrNotFound", key, err)
		}
	}
}

func TestLocalRejectsEscapingKeys(t *testing.T) {
	parent := t.TempDir()
	root := filepath.Join(parent, "root")
	writeFile(t, root, "in.csv", "in")
	writeFile(t, parent, "outside.csv", "out")
	l := newLocal(t, root)
	for _, key := range []string{"../outside.csv", "a/../../outside.csv", filepath.Join(parent, "outside.csv"), "/outside.csv"} {
		rc, _, err := l.Open(context.Background(), key)
		if err == nil {
			rc.Close()
			t.Errorf("Open(%q) succeeded", key)
		}
	}
}

func TestLocalMissingRoot(t *testing.T) {
	l := newLocal(t, filepath.Join(t.TempDir(), "not-created-yet"))
	var err error
	for _, e := range l.List(context.Background(), "", "") {
		err = e
	}
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("List on a missing root: %v, want an fs.ErrNotExist error", err)
	}
	if _, _, err := l.Open(context.Background(), "x.csv"); !errors.Is(err, fs.ErrNotExist) || errors.Is(err, remote.ErrNotFound) {
		t.Errorf("Open on a missing root: %v, want fs.ErrNotExist but not ErrNotFound", err)
	}
	if _, err := remote.NewLocal(""); err == nil {
		t.Error("NewLocal(\"\") succeeded")
	}
}

func TestLocalETagIsSizeAndMtimeNano(t *testing.T) {
	root := t.TempDir()
	writeFile(t, root, "f.csv", "12345")
	mtime := time.Unix(1_700_000_000, 123_456_789)
	if err := os.Chtimes(filepath.Join(root, "f.csv"), mtime, mtime); err != nil {
		t.Fatal(err)
	}
	for o, err := range newLocal(t, root).List(context.Background(), "", "") {
		if err != nil {
			t.Fatal(err)
		}
		if want := "5-1700000000123456789"; o.ETag != want || !o.ModTime.Equal(mtime) {
			t.Errorf("object = %+v, want ETag %s and ModTime %v", o, want, mtime)
		}
	}
}

// TestLocalReexpressesGlobScan checks the claim made for the local
// backend: a glob scan ordered by (modtime, path) is List plus a path.Match filter
// plus a sort, with identical results.
func TestLocalReexpressesGlobScan(t *testing.T) {
	root := t.TempDir()
	base := time.Unix(1_700_000_000, 0)
	files := map[string]time.Duration{ // name -> mtime offset
		"b.csv": 0, "a.csv": 0, // same mtime: path breaks the tie
		"c.csv": -time.Hour, "d.txt": time.Minute, "e.csv": 2 * time.Minute,
		"sub/f.csv": 3 * time.Minute, // glob "*.csv" does not descend
	}
	for name, off := range files {
		writeFile(t, root, name, name)
		if err := os.Chtimes(filepath.Join(root, name), base.Add(off), base.Add(off)); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(filepath.Join(root, "dir.csv"), 0o755); err != nil {
		t.Fatal(err)
	}

	type cand struct {
		path  string
		mtime int64
	}
	order := func(c []cand) []string {
		sort.Slice(c, func(i, j int) bool {
			if c[i].mtime != c[j].mtime {
				return c[i].mtime < c[j].mtime
			}
			return c[i].path < c[j].path
		})
		out := make([]string, len(c))
		for i := range c {
			out[i] = c[i].path
		}
		return out
	}

	// The reference: filepath.Glob + stat, exactly as a drop-folder scanner does it.
	matches, err := filepath.Glob(filepath.Join(root, "*.csv"))
	if err != nil {
		t.Fatal(err)
	}
	var ref []cand
	for _, p := range matches {
		info, err := os.Stat(p)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		ref = append(ref, cand{filepath.Base(p), info.ModTime().UnixNano()})
	}

	// The same scan on the Reader.
	var viaList []cand
	for o, err := range newLocal(t, root).List(context.Background(), "", "") {
		if err != nil {
			t.Fatal(err)
		}
		if ok, _ := path.Match("*.csv", o.Key); ok {
			viaList = append(viaList, cand{o.Key, o.ModTime.UnixNano()})
		}
	}
	got, want := order(viaList), order(ref)
	if !slices.Equal(got, want) {
		t.Errorf("List+Match = %q, glob scan = %q", got, want)
	}
	if wantFixed := []string{"c.csv", "a.csv", "b.csv", "e.csv"}; !slices.Equal(want, wantFixed) {
		t.Errorf("reference scan = %q, want %q", want, wantFixed)
	}
}

func TestLocalDeepTreeAndPruning(t *testing.T) {
	root := t.TempDir()
	keys := []string{"a-b/z", "a/b/c/1.csv", "a/b/c/2.csv", "a/b/d.csv", "a/e.csv", "a0", "m/n/o/p.csv"}
	for _, k := range keys {
		writeFile(t, root, k, k)
	}
	l := newLocal(t, root)
	for _, c := range []struct{ prefix, after string }{
		{"", ""}, {"a/", ""}, {"a/b/", "a/b/c/1.csv"}, {"", "a/b/c/2.csv"}, {"", "a/b"}, {"a/b/c", ""}, {"m/n", "m/n/o/p"},
	} {
		var want []string
		for _, k := range slices.Sorted(slices.Values(keys)) {
			if strings.HasPrefix(k, c.prefix) && k > c.after {
				want = append(want, k)
			}
		}
		if got := keysOf(t, l, c.prefix, c.after); !slices.Equal(got, want) {
			t.Errorf("List(%q, %q) = %q, want %q", c.prefix, c.after, got, want)
		}
	}
}

func dirKeys(t *testing.T, r remote.DirLister, prefix, after string) []string {
	t.Helper()
	var keys []string
	for o, err := range r.ListDir(context.Background(), prefix, after) {
		if err != nil {
			t.Fatalf("ListDir(%q, %q): %v", prefix, after, err)
		}
		keys = append(keys, o.Key)
	}
	return keys
}

func TestLocalListDirIsOneLevel(t *testing.T) {
	root := t.TempDir()
	for _, k := range []string{"in.csv", "in2.csv", "arch/old.csv", "arch/deep/older.csv", "a/b.csv", "a/bc/x.csv", "a/b/y.csv"} {
		writeFile(t, root, k, k)
	}
	l := newLocal(t, root)
	for _, c := range []struct {
		prefix, after string
		want          []string
	}{
		{"", "", []string{"in.csv", "in2.csv"}},
		{"in", "", []string{"in.csv", "in2.csv"}},
		{"in", "in.csv", []string{"in2.csv"}},
		{"arch/", "", []string{"arch/old.csv"}},
		{"arch", "", nil}, // "arch" names the directory, whose entry is not a file
		{"a/b", "", []string{"a/b.csv"}},
		{"a/b/", "", []string{"a/b/y.csv"}},
	} {
		if got := dirKeys(t, l, c.prefix, c.after); !slices.Equal(got, c.want) {
			t.Errorf("ListDir(%q, %q) = %q, want %q", c.prefix, c.after, got, c.want)
		}
	}
	// Prefixes that cannot name a directory below the root hold nothing, and never escape it.
	writeFile(t, filepath.Dir(root), "outside.csv", "o")
	for _, prefix := range []string{"../", "a/../", "a//", "/", "/a/", "./", "nope/", "in.csv/", "a/b.csv/x"} {
		if got := dirKeys(t, l, prefix, ""); len(got) != 0 {
			t.Errorf("ListDir(%q) = %q, want nothing", prefix, got)
		}
	}
}

// TestLocalListDirNeverEntersSiblings is the cost claim of ListDir: a drop folder's
// big archive/ sub-folder is not read. The filesystem is wrapped to record every
// path the walk touches.
func TestLocalListDirNeverEntersSiblings(t *testing.T) {
	root := t.TempDir()
	for _, k := range []string{"a.csv", "b.csv", "archive/x.csv", "archive/2025/y.csv", "in/c.csv", "in/sub/d.csv", "in/sub2/e.csv"} {
		writeFile(t, root, k, k)
	}
	l := newLocal(t, root)
	touched := &touchLog{}
	l.SetFSWrapForTest(func(inner fs.FS) fs.FS { return &countingFS{inner: inner, log: touched} })

	for _, c := range []struct {
		prefix string
		want   []string
		reads  []string // the directories read, exactly
	}{
		{"", []string{"a.csv", "b.csv"}, []string{"."}},
		{"a", []string{"a.csv"}, []string{"."}},
		{"in/", []string{"in/c.csv"}, []string{"in"}},
		{"in/c", []string{"in/c.csv"}, []string{"in"}},
	} {
		touched.reset()
		if got := dirKeys(t, l, c.prefix, ""); !slices.Equal(got, c.want) {
			t.Errorf("ListDir(%q) = %q, want %q", c.prefix, got, c.want)
		}
		if got := touched.dirs(); !slices.Equal(got, c.reads) {
			t.Errorf("ListDir(%q) read directories %q, want only %q", c.prefix, got, c.reads)
		}
		for _, p := range touched.all() {
			if strings.HasPrefix(p, "archive") || strings.Contains(p, "sub") {
				t.Errorf("ListDir(%q) touched %q", c.prefix, p)
			}
		}
	}

	// The same instrument sees List walk everything, so it can tell the two apart.
	touched.reset()
	keysOf(t, l, "", "")
	if len(touched.dirs()) < 5 {
		t.Errorf("List read only %q; the counting filesystem is not observing", touched.dirs())
	}
}

type touchLog struct {
	mu      sync.Mutex
	readDir []string
	other   []string
}

func (l *touchLog) reset() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.readDir, l.other = nil, nil
}

func (l *touchLog) dirs() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Sorted(slices.Values(l.readDir))
}

func (l *touchLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append(slices.Clone(l.readDir), l.other...)
}

type countingFS struct {
	inner fs.FS
	log   *touchLog
}

func (c *countingFS) Open(name string) (fs.File, error) {
	c.log.mu.Lock()
	c.log.other = append(c.log.other, name)
	c.log.mu.Unlock()
	return c.inner.Open(name)
}

func (c *countingFS) ReadDir(name string) ([]fs.DirEntry, error) {
	c.log.mu.Lock()
	c.log.readDir = append(c.log.readDir, name)
	c.log.mu.Unlock()
	return fs.ReadDir(c.inner, name)
}

func (c *countingFS) Stat(name string) (fs.FileInfo, error) {
	c.log.mu.Lock()
	c.log.other = append(c.log.other, name)
	c.log.mu.Unlock()
	return fs.Stat(c.inner, name)
}

func TestLocalListDirUnreadableSibling(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	root := t.TempDir()
	writeFile(t, root, "a.csv", "a")
	writeFile(t, root, "locked/x.csv", "x")
	locked := filepath.Join(root, "locked")
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
	l := newLocal(t, root)

	if got := dirKeys(t, l, "", ""); !slices.Equal(got, []string{"a.csv"}) {
		t.Errorf("ListDir with an unreadable sibling = %q", got)
	}
	// Asking for the unreadable directory itself is an error, not silence.
	var err error
	for _, e := range l.ListDir(context.Background(), "locked/", "") {
		err = e
	}
	if !errors.Is(err, fs.ErrPermission) {
		t.Errorf("ListDir of an unreadable directory = %v, want a permission error", err)
	}
}

func TestLocalListDirDoesNotFollowSymlinkedDirs(t *testing.T) {
	root := t.TempDir()
	writeFile(t, root, "real/x.csv", "x")
	if err := os.Symlink("real", filepath.Join(root, "link")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	l := newLocal(t, root)
	if got := dirKeys(t, l, "real/", ""); !slices.Equal(got, []string{"real/x.csv"}) {
		t.Errorf("ListDir(real/) = %q", got)
	}
	if got := dirKeys(t, l, "link/", ""); len(got) != 0 {
		t.Errorf("ListDir(link/) entered a symlinked directory: %q", got)
	}
	if got := keysOf(t, l, "link/", ""); len(got) != 0 {
		t.Errorf("List(link/) = %q; List and ListDir must agree", got)
	}
}

func TestLocalRootThatIsNotADirectory(t *testing.T) {
	f := filepath.Join(t.TempDir(), "file.txt")
	if err := os.WriteFile(f, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	l := newLocal(t, f)
	ctx := context.Background()
	var listErr, dirErr error
	for _, e := range l.List(ctx, "", "") {
		listErr = e
	}
	for _, e := range l.ListDir(ctx, "", "") {
		dirErr = e
	}
	_, _, openErr := l.Open(ctx, "x.csv")
	for name, err := range map[string]error{"List": listErr, "ListDir": dirErr, "Open": openErr} {
		if !errors.Is(err, syscall.ENOTDIR) {
			t.Errorf("%s on a root that is a file: %v, want errors.Is(err, syscall.ENOTDIR)", name, err)
		}
		if errors.Is(err, remote.ErrNotFound) || errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s on a root that is a file: %v must not read as not-found", name, err)
		}
	}
}

// plainReader hides any DirLister the wrapped Reader has.
type plainReader struct{ remote.Reader }

func TestListDirFallbackFiltersList(t *testing.T) {
	root := t.TempDir()
	keys := []string{"a.csv", "a/b.csv", "a/bc/x.csv", "a/b/y.csv", "z/q.csv"}
	for _, k := range keys {
		writeFile(t, root, k, k)
	}
	l := newLocal(t, root)
	for _, c := range []struct{ prefix, after string }{{"", ""}, {"a", ""}, {"a/", ""}, {"a/b", ""}, {"a/", "a/b.csv"}, {"nope", ""}} {
		var viaFallback, viaNative []string
		for o, err := range remote.ListDir(context.Background(), plainReader{l}, c.prefix, c.after) {
			if err != nil {
				t.Fatal(err)
			}
			viaFallback = append(viaFallback, o.Key)
		}
		for o, err := range remote.ListDir(context.Background(), l, c.prefix, c.after) {
			if err != nil {
				t.Fatal(err)
			}
			viaNative = append(viaNative, o.Key)
		}
		if !slices.Equal(viaFallback, viaNative) {
			t.Errorf("ListDir(%q, %q): fallback %q, native %q", c.prefix, c.after, viaFallback, viaNative)
		}
	}
}
