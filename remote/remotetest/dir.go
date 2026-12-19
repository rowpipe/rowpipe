package remotetest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/rowpipe/rowpipe/remote"
)

// testListDir runs the remote.DirLister contract against backends that implement
// it, and is skipped for those that do not (probed with an empty store, so a skip
// costs no seeding).
func testListDir(t *testing.T, newReader NewReader) {
	if _, isDirLister := newReader(t, nil, Options{}).(remote.DirLister); !isDirLister {
		t.Skip("backend does not implement remote.DirLister")
	}
	cases := []struct {
		name string
		fn   func(*testing.T, NewReader)
	}{
		{"Empty", testDirEmpty},
		{"DirectChildrenOnly", testDirPrefixes},
		{"PaginationOverCommonPrefixes", testDirPagination},
		{"EarlyStop", testDirEarlyStop},
		{"ContextCancel", testDirContextCancel},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.fn(t, newReader) })
	}
}

func dirLister(t *testing.T, newReader NewReader, seeds []Seed, opts Options) remote.DirLister {
	t.Helper()
	d, isDirLister := newReader(t, seeds, opts).(remote.DirLister)
	if !isDirLister {
		t.Fatal("Reader stopped implementing remote.DirLister")
	}
	return d
}

func listDir(t *testing.T, ctx context.Context, d remote.DirLister, prefix, startAfter string) []remote.Object {
	t.Helper()
	var out []remote.Object
	for obj, err := range d.ListDir(ctx, prefix, startAfter) {
		if err != nil {
			t.Fatalf("ListDir(%q, %q): unexpected error after %d objects: %v", prefix, startAfter, len(out), err)
		}
		out = append(out, obj)
	}
	return out
}

// wantDirKeys is the model of ListDir: the keys with the prefix, strictly after the
// cursor, that have no "/" after the prefix.
func wantDirKeys(all []string, prefix, startAfter string) []string {
	var out []string
	for _, k := range all {
		if rest, ok := strings.CutPrefix(k, prefix); ok && !strings.Contains(rest, "/") && k > startAfter {
			out = append(out, k)
		}
	}
	return out
}

func seedsOf(keys []string) []Seed {
	seeds := make([]Seed, len(keys))
	for i, k := range keys {
		seeds[i] = Bytes(k, []byte("content of "+k))
	}
	return seeds
}

func sortedCopy(keys []string) []string {
	return slices.Sorted(slices.Values(keys))
}

func testDirEmpty(t *testing.T, newReader NewReader) {
	ctx := testCtx(t)
	d := dirLister(t, newReader, nil, Options{})
	if got := listDir(t, ctx, d, "", ""); len(got) != 0 {
		t.Errorf("ListDir on an empty store yielded %q", keysOf(got))
	}
	// Keys exist, but only below the level asked for: nothing to yield, and no error.
	d = dirLister(t, newReader, seedsOf([]string{"only/nested/a.csv", "only/nested/b.csv", "other/c.csv"}), Options{PageSize: 1})
	for _, prefix := range []string{"", "only/", "only", "nope/", "only/nested/zzz", "other/c.csv/"} {
		want := wantDirKeys([]string{"only/nested/a.csv", "only/nested/b.csv", "other/c.csv"}, prefix, "")
		equalKeys(t, fmt.Sprintf("ListDir(%q, \"\")", prefix), keysOf(listDir(t, ctx, d, prefix, "")), want)
	}
}

// dirFixtureKeys mixes files and directories at several depths and names that are
// prefixes of one another ("a", "a.csv", "a-b.csv", "a/", "a/b.csv", "a/b/", "a/bc/").
var dirFixtureKeys = []string{
	"top.csv", "t.csv", "z.csv", "a.csv", "a-b.csv", "a0.csv",
	"a/b.csv", "a/c.csv", "a/bc/x.csv", "a/b/y.csv", "a/d/e/f.csv",
	"sp ace/x y.csv", "sp ace.csv",
}

func testDirPrefixes(t *testing.T, newReader NewReader) {
	ctx := testCtx(t)
	d := dirLister(t, newReader, seedsOf(dirFixtureKeys), Options{})
	all := sortedCopy(dirFixtureKeys)

	// The documented examples, spelled out so a wrong model cannot hide a wrong backend.
	for prefix, want := range map[string][]string{
		"":     {"a-b.csv", "a.csv", "a0.csv", "sp ace.csv", "t.csv", "top.csv", "z.csv"},
		"a/":   {"a/b.csv", "a/c.csv"},
		"a/b":  {"a/b.csv"}, // not a/bc/x.csv, not a/b/y.csv
		"a/b/": {"a/b/y.csv"},
		"a/d/": nil, // only a/d/e/f.csv below: a sub-directory, not a child
		"a":    {"a-b.csv", "a.csv", "a0.csv"},
		"t":    {"t.csv", "top.csv"},
	} {
		equalKeys(t, fmt.Sprintf("ListDir(%q, \"\")", prefix), keysOf(listDir(t, ctx, d, prefix, "")), want)
	}

	prefixes := []string{
		"", "a", "a-", "a/", "a/b", "a/b/", "a/bc", "a/bc/", "a/d", "a/d/", "a/d/e/", "a/b.csv", "a/b.csv/",
		"t", "to", "nomatch", "nomatch/x", "sp ", "sp ace", "sp ace/", "a/x", "A",
	}
	afters := []string{"", "a-b.csv", "a/", "a/b.csv", "a/bc/x.csv", "a0.csv", "t", "zzz"}
	for _, prefix := range prefixes {
		for _, after := range afters {
			equalKeys(t, fmt.Sprintf("ListDir(%q, %q)", prefix, after),
				keysOf(listDir(t, ctx, d, prefix, after)), wantDirKeys(all, prefix, after))
		}
	}

	// A listed object is the same object List reports.
	r := d.(remote.Reader)
	byKey := map[string]remote.Object{}
	for _, o := range list(t, ctx, r, "", "") {
		byKey[o.Key] = o
	}
	for _, prefix := range []string{"", "a/"} {
		for _, o := range listDir(t, ctx, d, prefix, "") {
			l, ok := byKey[o.Key]
			if !ok || o.Size != l.Size || o.ETag != l.ETag || !o.ModTime.Equal(l.ModTime) {
				t.Errorf("ListDir(%q) reports %+v, List reports %+v", prefix, o, l)
			}
		}
	}
}

func testDirPagination(t *testing.T, newReader NewReader) {
	ctx := testCtx(t)
	// Twelve directories sort before the first file, so with a small page the first
	// pages hold nothing but common prefixes; "d05.csv" and "d05/" interleave, and
	// "d05/z/w.csv" sits two levels down.
	var keys []string
	for i := range 12 {
		keys = append(keys, fmt.Sprintf("d%02d/x.csv", i))
	}
	keys = append(keys, "a.csv", "d05.csv", "d05/y.csv", "d05/z/w.csv", "e.csv", "f1.csv", "f2.csv", "zz.csv")
	d := dirLister(t, newReader, seedsOf(keys), Options{PageSize: 3})
	all := sortedCopy(keys)

	for _, c := range []struct{ prefix, after string }{
		{"", ""},
		{"", "a.csv"},
		{"", "d05.csv"},
		{"", "d05/"},      // inside a common prefix
		{"", "d11/x.csv"}, // past every directory
		{"", "f1.csv"},
		{"", "zz.csv"},
		{"d0", ""}, // a name prefix: d05.csv only, never d00/x.csv
		{"d05", ""},
		{"d05/", ""},
		{"d05/", "d05/x.csv"},
		{"d1", ""},
		{"d05/z/", ""},
	} {
		equalKeys(t, fmt.Sprintf("ListDir(%q, %q) across pages", c.prefix, c.after),
			keysOf(listDir(t, ctx, d, c.prefix, c.after)), wantDirKeys(all, c.prefix, c.after))
	}

	// Resuming from the last key, two at a time, visits every direct child once.
	var resumed []string
	cursor := ""
	for {
		n := 0
		for obj, err := range d.ListDir(ctx, "", cursor) {
			if err != nil {
				t.Fatalf("resume ListDir(%q): %v", cursor, err)
			}
			resumed = append(resumed, obj.Key)
			cursor = obj.Key
			if n++; n == 2 {
				break
			}
		}
		if n < 2 {
			break
		}
	}
	equalKeys(t, "direct children collected by resuming from the last key", resumed, wantDirKeys(all, "", ""))
}

func testDirEarlyStop(t *testing.T, newReader NewReader) {
	ctx := testCtx(t)
	keys := []string{"x/1.csv", "x/2.csv", "x/3.csv", "x/4.csv", "x/5.csv", "x/6.csv", "x/sub/1.csv", "y.csv"}
	d := dirLister(t, newReader, seedsOf(keys), Options{PageSize: 2})
	n := 0
	for _, err := range d.ListDir(ctx, "x/", "") {
		if err != nil {
			t.Fatal(err)
		}
		if n++; n == 1 {
			break
		}
	}
	equalKeys(t, "listing after an abandoned listing", keysOf(listDir(t, ctx, d, "x/", "")),
		[]string{"x/1.csv", "x/2.csv", "x/3.csv", "x/4.csv", "x/5.csv", "x/6.csv"})
}

func testDirContextCancel(t *testing.T, newReader NewReader) {
	root := testCtx(t)
	d := dirLister(t, newReader, pageSeeds(20), Options{PageSize: 5})

	t.Run("AlreadyCancelled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(root)
		cancel()
		n := 0
		var err error
		for _, e := range d.ListDir(ctx, "page/", "") {
			n++
			if e != nil {
				err = e
			}
		}
		if n != 1 || !errors.Is(err, context.Canceled) {
			t.Errorf("ListDir on a cancelled context yielded %d elements, error %v; want exactly one, context.Canceled", n, err)
		}
	})

	t.Run("MidStream", func(t *testing.T) {
		ctx, cancel := context.WithCancel(root)
		defer cancel()
		const cancelAfter = 3
		var objects, extra int
		var failure error
		for _, err := range d.ListDir(ctx, "page/", "") {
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
		if objects != cancelAfter || !errors.Is(failure, context.Canceled) || extra != 0 {
			t.Errorf("got %d objects, error %v, %d elements after the error; want %d, context.Canceled, 0",
				objects, failure, extra, cancelAfter)
		}
	})
}
