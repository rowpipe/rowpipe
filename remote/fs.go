package remote

// This file is the listing shared by backends whose store is a directory tree:
// Local, and remote/sftp through ListFS and ListDirFS.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"iter"
	"path"
	"slices"
	"strings"
	"syscall"
)

// tempPrefix starts the file name of an upload in progress in a directory-tree
// backend. Such files are never objects: not listed, opened, stored or deleted.
const tempPrefix = ".remote-tmp-"

// TempName returns a fresh file name for an upload in progress, for a Writer that
// writes beside the target and renames into place. ListFS, ListDirFS and Local
// never report a file so named.
func TempName() string {
	var b [12]byte
	rand.Read(b[:]) // never fails (documented since Go 1.24)
	return tempPrefix + hex.EncodeToString(b[:])
}

// IsTempKey reports whether the last segment of key is a TempName-style name,
// which a directory-tree backend treats as naming no object.
func IsTempKey(key string) bool {
	return strings.HasPrefix(path.Base(key), tempPrefix)
}

// FileObject describes a regular file of a directory-tree backend: size and
// modification time from info, and the synthesized "{size}-{mtimeNano}" ETag.
func FileObject(key string, info fs.FileInfo) Object {
	return Object{
		Key:     key,
		Size:    info.Size(),
		ModTime: info.ModTime(),
		ETag:    fmt.Sprintf("%d-%d", info.Size(), info.ModTime().UnixNano()),
	}
}

// ListFS lists the regular files of fsys with the semantics of Reader.List; a key
// is the file's path in fsys. It is for backends over a remote directory tree, so
// unlike Local it does not hide failures: a sub-directory or symlink is left out
// only when reading it fails with fs.ErrNotExist or fs.ErrPermission, and any other
// failure (a dropped connection) ends the listing with that error, so a cursor
// consumer never skips files it was not told about.
//
// Directories are read one at a time. A symlink counts as the regular file it
// points to; a symlinked directory is not entered.
func ListFS(ctx context.Context, fsys fs.FS, prefix, startAfter string) iter.Seq2[Object, error] {
	return func(yield func(Object, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(Object{}, err)
			return
		}
		w := walker{ctx: ctx, fsys: fsys, prefix: prefix, startAfter: startAfter, yield: yield, isSkippable: isAbsentOrForbidden}
		w.dir(".", "")
	}
}

// ListDirFS is ListFS for one directory level, with the semantics of
// DirLister.ListDir. It reads only the directory the prefix names. For symlinked
// directories on the way there to be refused, fsys must implement fs.ReadLinkFS.
func ListDirFS(ctx context.Context, fsys fs.FS, prefix, startAfter string) iter.Seq2[Object, error] {
	return func(yield func(Object, error) bool) {
		if err := ctx.Err(); err != nil {
			yield(Object{}, err)
			return
		}
		w := walker{ctx: ctx, fsys: fsys, prefix: prefix, startAfter: startAfter, yield: yield, isFlat: true, isSkippable: isAbsentOrForbidden}
		w.flat(fsys)
	}
}

func isAbsentOrForbidden(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, fs.ErrPermission)
}

// errNoDir marks a directory path that names nothing listable.
var errNoDir = errors.New("remote: no such plain directory")

// requirePlainDirs checks, component by component, that dirPath is made of real
// directories: a missing component, a file, or a symlink (which List never follows
// either) is errNoDir, anything else that fails is returned as is.
func requirePlainDirs(fsys fs.FS, dirPath string) error {
	for end := 0; end < len(dirPath); end++ {
		if next := strings.IndexByte(dirPath[end:], '/'); next >= 0 {
			end += next
		} else {
			end = len(dirPath)
		}
		info, err := fs.Lstat(fsys, dirPath[:end])
		switch {
		case errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR):
			return errNoDir
		case err != nil:
			return err
		case !info.IsDir():
			return errNoDir
		}
	}
	return nil
}

type walker struct {
	ctx        context.Context
	fsys       fs.FS
	prefix     string
	startAfter string
	yield      func(Object, error) bool
	isFlat     bool // ListDir: read the one directory, enter no sub-directory
	stopped    bool // the consumer broke out of the loop, or an error was yielded
	// isSkippable reports whether a sub-directory or symlink failing with err is
	// left out of the listing instead of failing it.
	isSkippable func(error) bool
}

// flat lists the direct children that prefix names. statFS is where the directory
// part of prefix is checked: the unwrapped filesystem, so that it keeps Lstat.
func (w *walker) flat(statFS fs.FS) {
	dirKey := w.prefix[:strings.LastIndexByte(w.prefix, '/')+1] // "" or "a/b/"
	dirPath := "."
	if dirKey != "" {
		dirPath = strings.TrimSuffix(dirKey, "/")
		if ValidateKey(dirPath) != nil || !fs.ValidPath(dirPath) {
			return // no listable key lives below such a path
		}
		switch err := requirePlainDirs(statFS, dirPath); {
		case errors.Is(err, errNoDir):
			// A missing root is an error, not an empty directory.
			if _, rootErr := fs.Stat(statFS, "."); rootErr != nil {
				w.fail(rootErr)
			}
			return
		case err != nil:
			w.fail(err)
			return
		}
	}
	w.dir(dirPath, dirKey)
}

// emit hands one element to the consumer and records whether the walk must stop.
func (w *walker) emit(obj Object, err error) {
	if !w.yield(obj, err) || err != nil {
		w.stopped = true
	}
}

// fail yields err. A cancelled context is reported as such, whatever it made the
// filesystem return.
func (w *walker) fail(err error) {
	if ctxErr := w.ctx.Err(); ctxErr != nil {
		err = fmt.Errorf("%w (%v)", ctxErr, err)
	}
	w.emit(Object{}, fmt.Errorf("remote: list: %w", err))
}

// dir walks one directory (an fs path; "." is the root) whose keys start with
// keyPrefix, returning early once w.stopped is set. A recursive walk skips a
// sub-directory that isSkippable allows but fails on the root; a flat walk has only
// the one directory the caller asked for, so it fails on any read error except
// "not there".
func (w *walker) dir(dirPath, keyPrefix string) {
	entries, err := fs.ReadDir(w.fsys, dirPath)
	if err != nil {
		isGone := errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR)
		isFatal := dirPath == "." || (w.isFlat && !isGone) || (!w.isFlat && !w.isSkippable(err))
		if isFatal || w.ctx.Err() != nil {
			w.fail(err)
		}
		return
	}
	// Order by the key each entry's subtree starts with: a directory sorts as
	// "name/", which is how its keys compare against its siblings.
	sortKey := func(e fs.DirEntry) string {
		if e.IsDir() {
			return e.Name() + "/"
		}
		return e.Name()
	}
	slices.SortFunc(entries, func(a, b fs.DirEntry) int { return strings.Compare(sortKey(a), sortKey(b)) })

	for _, e := range entries {
		key := keyPrefix + e.Name()
		fsPath := e.Name()
		if dirPath != "." {
			fsPath = dirPath + "/" + e.Name()
		}
		if e.IsDir() {
			if w.isFlat {
				continue
			}
			sub := key + "/"
			if w.canHoldKeys(sub) {
				w.dir(fsPath, sub)
			}
			if w.stopped {
				return
			}
			continue
		}
		if key <= w.startAfter || !strings.HasPrefix(key, w.prefix) || ValidateKey(key) != nil || IsTempKey(key) {
			continue
		}
		info, err := w.regularFileInfo(fsPath, e)
		if err != nil {
			w.fail(err)
			return
		}
		if info == nil {
			continue
		}
		if err := w.ctx.Err(); err != nil {
			w.emit(Object{}, err)
			return
		}
		if w.emit(FileObject(key, info), nil); w.stopped {
			return
		}
	}
}

// canHoldKeys reports whether some key beginning with sub (a directory's "name/")
// can both match the prefix and sort after startAfter.
func (w *walker) canHoldKeys(sub string) bool {
	if !strings.HasPrefix(sub, w.prefix) && !strings.HasPrefix(w.prefix, sub) {
		return false
	}
	if sub < w.startAfter && !strings.HasPrefix(w.startAfter, sub) {
		return false
	}
	return true
}

// regularFileInfo returns the entry's FileInfo when it is a regular file, following
// a symlink to its target (but never into a directory). It returns nil, nil for an
// entry to leave out, and an error when the failure must end the listing.
func (w *walker) regularFileInfo(fsPath string, e fs.DirEntry) (fs.FileInfo, error) {
	var info fs.FileInfo
	var err error
	if e.Type()&fs.ModeSymlink != 0 {
		info, err = fs.Stat(w.fsys, fsPath)
	} else {
		info, err = e.Info()
	}
	switch {
	case err != nil && !w.isSkippable(err):
		return nil, err
	case err != nil || !info.Mode().IsRegular():
		return nil, nil
	}
	return info, nil
}
