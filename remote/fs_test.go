package remote_test

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/rowpipe/rowpipe/remote"
)

// faultyFS fails the reads of one directory.
type faultyFS struct {
	fstest.MapFS
	dir string
	err error
}

func (f faultyFS) ReadDir(name string) ([]fs.DirEntry, error) {
	if name == f.dir {
		return nil, f.err
	}
	return f.MapFS.ReadDir(name)
}

func drain(seq func(func(remote.Object, error) bool)) (keys []string, failure error) {
	for o, err := range seq {
		if err != nil {
			return keys, err
		}
		keys = append(keys, o.Key)
	}
	return keys, nil
}

// A remote tree must not drop a sub-tree silently: only "gone" and "forbidden"
// are left out.
func TestListFSFailsOnUnreadableSubdirectory(t *testing.T) {
	files := fstest.MapFS{"a.csv": {}, "b/c.csv": {}, "d.csv": {}}
	lost := errors.New("connection lost")
	for _, c := range []struct {
		err  error
		keys []string
		want error
	}{
		{fs.ErrPermission, []string{"a.csv", "d.csv"}, nil},
		{fs.ErrNotExist, []string{"a.csv", "d.csv"}, nil},
		{lost, []string{"a.csv"}, lost},
	} {
		keys, err := drain(remote.ListFS(t.Context(), faultyFS{files, "b", c.err}, "", ""))
		if !slices.Equal(keys, c.keys) || !errors.Is(err, c.want) {
			t.Errorf("sub-directory failing with %v: keys %q, error %v", c.err, keys, err)
		}
	}
}

func put(l *remote.Local, key, content string) error {
	return l.Put(context.Background(), key, strings.NewReader(content), int64(len(content)))
}

func TestLocalWritesStayInPlainDirectories(t *testing.T) {
	root := t.TempDir()
	l := newLocal(t, root)
	if err := put(l, "real/a.csv", "a"); err != nil {
		t.Fatal(err)
	}
	for link, target := range map[string]string{"dir-link": "real", "file-link": "real/a.csv"} {
		if err := os.Symlink(target, filepath.Join(root, link)); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range []string{"dir-link/new.csv", "dir-link/sub/new.csv", "real/a.csv/below", "real"} {
		if err := put(l, key, "x"); err == nil {
			t.Errorf("Put(%q) succeeded", key)
		}
	}
	if err := l.Delete(t.Context(), "dir-link/a.csv"); err == nil {
		t.Error("Delete through a symlinked directory succeeded")
	}
	// Deleting a link removes the link, not the file it points to.
	if err := l.Delete(t.Context(), "file-link"); err != nil {
		t.Fatal(err)
	}
	keys, err := drain(l.List(t.Context(), "", ""))
	if err != nil || !slices.Equal(keys, []string{"real/a.csv"}) {
		t.Errorf("List = %q, %v", keys, err)
	}
	// Failed writes left nothing behind.
	entries, err := os.ReadDir(filepath.Join(root, "real"))
	if err != nil || len(entries) != 1 {
		t.Errorf("real/ holds %v, %v", entries, err)
	}
}

func TestLocalHidesUploadsInProgress(t *testing.T) {
	root := t.TempDir()
	name := remote.TempName()
	if err := os.WriteFile(filepath.Join(root, name), []byte("half"), 0o600); err != nil {
		t.Fatal(err)
	}
	l := newLocal(t, root)
	for what, seq := range map[string]func(func(remote.Object, error) bool){
		"List": l.List(t.Context(), "", ""), "ListDir": l.ListDir(t.Context(), "", ""),
	} {
		if keys, err := drain(seq); err != nil || len(keys) != 0 {
			t.Errorf("%s = %q, %v", what, keys, err)
		}
	}
	if rc, _, err := l.Open(t.Context(), name); !errors.Is(err, remote.ErrNotFound) {
		if err == nil {
			rc.Close()
		}
		t.Errorf("Open: %v, want ErrNotFound", err)
	}
	if err := put(l, name, "x"); err == nil {
		t.Error("Put of a reserved name succeeded")
	}
	if err := l.Delete(t.Context(), name); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, name)); err != nil {
		t.Errorf("Delete removed an upload in progress: %v", err)
	}
}

func TestLocalPutDoesNotCreateTheRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "gone")
	l := newLocal(t, root)
	if err := l.Put(t.Context(), "a", io.LimitReader(strings.NewReader("x"), 1), 1); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Put: %v, want fs.ErrNotExist", err)
	}
	if _, err := os.Stat(root); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("root: %v", err)
	}
}
