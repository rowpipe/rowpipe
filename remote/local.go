package remote

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"iter"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"
)

// Local serves the regular files under a directory as objects: the reference
// Reader and the test double for the network backends. It ports the scan rules of a
// glob-driven drop folder: only regular files count (directories, sockets, devices
// are ignored), an entry that cannot be stat'ed is skipped rather than failing the
// scan, and a symlink to a regular file counts as that file.
//
// A key is the file's slash-separated path below the root, so "in/2026.csv" is
// <root>/in/2026.csv, and List walks sub-directories (a glob such as "*.csv" is the
// consumer's filter: path.Match(pattern, key) does not cross "/"). The ETag is
// "{size}-{mtimeNano}".
//
// The root is opened per call with os.Root, so a key cannot leave it, by "..", an
// absolute name or a symlink that points outside. Symlinked directories are not
// followed. The root need not exist when Local is built; a missing root surfaces as
// an error from List and Open (errors.Is(err, fs.ErrNotExist)), which a drop-folder
// consumer may choose to treat as "nothing yet". A root that exists but is not a
// directory is reported with errors.Is(err, syscall.ENOTDIR) (os.OpenRoot alone
// gives only text).
//
// Local also implements Writer. Put writes a temporary file beside the target and
// renames it into place, creating missing parent directories (never the root). A
// key cannot be both a file and a directory, and neither Put nor Delete goes
// through a symlinked directory. Delete leaves emptied directories in place.
//
// Local also implements DirLister: ListDir reads just the one directory the prefix
// names and never descends, so a drop folder with a large archive/ sub-folder is
// not re-read on every scan.
type Local struct {
	root string
	// wrapFS, when set, wraps the filesystem a call walks. Tests use it to observe
	// which directories are read.
	wrapFS func(fs.FS) fs.FS
}

var (
	_ Reader    = (*Local)(nil)
	_ DirLister = (*Local)(nil)
	_ Writer    = (*Local)(nil)
)

// NewLocal returns a Local over the files below root.
func NewLocal(root string) (*Local, error) {
	if root == "" {
		return nil, errors.New("remote: local root is empty")
	}
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("remote: local root: %w", err)
	}
	return &Local{root: abs}, nil
}

// List implements Reader. Directory entries are read one directory at a time and
// ordered so that keys come out in true byte order ("a-b" before "a/b"), and
// sub-trees that cannot hold a key in range are not entered.
func (l *Local) List(ctx context.Context, prefix, startAfter string) iter.Seq2[Object, error] {
	return func(yield func(Object, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(Object{}, err)
			return
		}
		root, err := l.openRoot("list")
		if err != nil {
			yield(Object{}, err)
			return
		}
		defer root.Close()
		w := walker{ctx: ctx, fsys: l.fsOf(root), prefix: prefix, startAfter: startAfter, yield: yield, isSkippable: skipAny}
		w.dir(".", "")
	}
}

// ListDir implements DirLister: the regular files directly inside the directory
// that prefix names, whose names start with the rest of prefix. Only that one
// directory is read. The directory part of prefix is followed only through plain
// directories (a symlinked directory is not entered, as in List), and a directory
// that does not exist, or is a file, holds nothing rather than being an error.
func (l *Local) ListDir(ctx context.Context, prefix, startAfter string) iter.Seq2[Object, error] {
	return func(yield func(Object, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(Object{}, err)
			return
		}
		root, err := l.openRoot("list")
		if err != nil {
			yield(Object{}, err)
			return
		}
		defer root.Close()

		w := walker{ctx: ctx, fsys: l.fsOf(root), prefix: prefix, startAfter: startAfter, yield: yield, isFlat: true, isSkippable: skipAny}
		w.flat(root.FS())
	}
}

// skipAny keeps the glob-scan rule: whatever cannot be read below the root is left
// out rather than failing the scan.
func skipAny(error) bool { return true }

// openRoot opens the root directory. os.OpenRoot reports a root that is not a
// directory with a bare "not a directory" text; this gives it the ENOTDIR errno so
// callers can match it with errors.Is(err, syscall.ENOTDIR).
func (l *Local) openRoot(op string) (*os.Root, error) {
	root, err := os.OpenRoot(l.root)
	if err == nil {
		return root, nil
	}
	if info, statErr := os.Stat(l.root); statErr == nil && !info.IsDir() {
		err = &fs.PathError{Op: "open", Path: l.root, Err: syscall.ENOTDIR}
	}
	return nil, fmt.Errorf("remote: %s local %s: %w", op, l.root, err)
}

func (l *Local) fsOf(root *os.Root) fs.FS {
	if l.wrapFS != nil {
		return l.wrapFS(root.FS())
	}
	return root.FS()
}

// Open implements Reader. A key that names a directory, or is not a path that can
// exist below the root (leading or trailing "/", empty segment), is ErrNotFound; a
// key with a ".." segment or control character is rejected by ValidateKey.
func (l *Local) Open(ctx context.Context, key string) (io.ReadCloser, Object, error) {
	if err := ctx.Err(); err != nil {
		return nil, Object{}, err
	}
	if err := ValidateKey(key); err != nil {
		return nil, Object{}, err
	}
	if !fs.ValidPath(key) || IsTempKey(key) {
		return nil, Object{}, fmt.Errorf("%w: %q", ErrNotFound, key)
	}
	root, err := l.openRoot("open")
	if err != nil {
		return nil, Object{}, err
	}
	defer root.Close()

	// Stat before Open: opening a FIFO would block, and a directory is not an object.
	if info, err := root.Stat(filepath.FromSlash(key)); err != nil {
		return nil, Object{}, openError(key, err)
	} else if !info.Mode().IsRegular() {
		return nil, Object{}, fmt.Errorf("%w: %q", ErrNotFound, key)
	}
	f, err := root.Open(filepath.FromSlash(key))
	if err != nil {
		return nil, Object{}, openError(key, err)
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, Object{}, fmt.Errorf("remote: open local %q: %w", key, err)
	}
	if !info.Mode().IsRegular() {
		f.Close()
		return nil, Object{}, fmt.Errorf("%w: %q", ErrNotFound, key)
	}
	return f, FileObject(key, info), nil
}

func openError(key string, err error) error {
	if isAbsent(err) {
		return fmt.Errorf("%w: %q", ErrNotFound, key)
	}
	return fmt.Errorf("remote: open local %q: %w", key, err)
}

// Put implements Writer.
func (l *Local) Put(ctx context.Context, key string, body io.Reader, size int64) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := ValidateObjectKey(key); err != nil {
		return err
	}
	if !fs.ValidPath(key) || IsTempKey(key) {
		return fmt.Errorf("remote: put local: %q cannot name a file", key)
	}
	if size < 0 {
		return fmt.Errorf("remote: put local %q: negative size %d", key, size)
	}
	root, err := l.openRoot("put")
	if err != nil {
		return err
	}
	defer root.Close()
	defer func() {
		if err != nil {
			err = fmt.Errorf("remote: put local %q: %w", key, err)
		}
	}()

	dir := path.Dir(key)
	if err := makePlainDirs(root, dir); err != nil {
		return err
	}
	tmp := filepath.FromSlash(path.Join(dir, TempName()))
	f, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o666)
	if err != nil {
		return err
	}
	isCommitted := false
	defer func() {
		if !isCommitted {
			f.Close() // a no-op error when already closed
			root.Remove(tmp)
		}
	}()

	content := NewPutBody(ctx, body, size)
	if _, err := io.Copy(f, content); err != nil {
		return err
	}
	if err := content.Err(); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := root.Rename(tmp, filepath.FromSlash(key)); err != nil {
		return err
	}
	isCommitted = true
	return nil
}

// makePlainDirs creates the directory dir ("." is the root) and its parents,
// refusing to pass through anything that is not a real directory.
func makePlainDirs(root *os.Root, dir string) error {
	if dir == "." {
		return nil
	}
	current := ""
	for seg := range strings.SplitSeq(dir, "/") {
		current = path.Join(current, seg)
		name := filepath.FromSlash(current)
		info, err := root.Lstat(name)
		if errors.Is(err, fs.ErrNotExist) {
			if err := root.Mkdir(name, 0o777); err != nil && !errors.Is(err, fs.ErrExist) {
				return err
			}
			info, err = root.Lstat(name)
		}
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("%q is not a directory", current)
		}
	}
	return nil
}

// Delete implements Writer. Only an object is removed: a key that names nothing, a
// directory or a special file is left alone without error.
func (l *Local) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := ValidateObjectKey(key); err != nil {
		return err
	}
	if !fs.ValidPath(key) || IsTempKey(key) {
		return nil
	}
	root, err := l.openRoot("delete")
	if err != nil {
		return err
	}
	defer root.Close()
	if err := deleteFile(root, key); err != nil {
		return fmt.Errorf("remote: delete local %q: %w", key, err)
	}
	return nil
}

func deleteFile(root *os.Root, key string) error {
	for i := range len(key) {
		if key[i] != '/' {
			continue
		}
		info, err := root.Lstat(filepath.FromSlash(key[:i]))
		switch {
		case isAbsent(err):
			return nil
		case err != nil:
			return err
		case info.Mode()&fs.ModeSymlink != 0:
			return fmt.Errorf("%q is a symlink, not a directory", key[:i])
		case !info.IsDir():
			return nil
		}
	}
	name := filepath.FromSlash(key)
	info, err := root.Lstat(name)
	if err == nil && info.Mode()&fs.ModeSymlink != 0 {
		info, err = root.Stat(name) // the link is an object when its target is a file
	}
	switch {
	case isAbsent(err):
		return nil
	case err != nil:
		return err
	case !info.Mode().IsRegular():
		return nil
	}
	if err := root.Remove(name); err != nil && !isAbsent(err) {
		return err
	}
	return nil
}

func isAbsent(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR)
}
