// Package remote lists and opens objects held on remote storage (S3-compatible
// buckets, GCS, SFTP) or on the local filesystem, behind one small interface.
//
// It deliberately does not produce a rowpipe.Source: the seam between storage and
// the pipeline is bytes. A consumer lists objects, opens one as an io.ReadCloser,
// and hands that stream to rowpipe.NewReader, xlsx.OpenReader or parquet's reader.
// This package is stdlib-only and does not import the rowpipe core; each network
// backend is its own module (remote/s3, ...) so a consumer pays only for the
// backends it imports.
//
// The Reader contract is executable: remotetest.Run checks any backend against it.
package remote

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"strings"
	"time"
	"unicode/utf8"
)

// Object describes one stored object.
type Object struct {
	// Key is the object's identity within its Reader, slash-separated, with no
	// leading slash for bucket backends. A Reader scoped to a prefix or root
	// directory reports keys relative to that scope.
	Key string
	// Size is the content length in bytes.
	Size int64
	// ModTime is the last-modified time. Precision is backend-specific (local
	// filesystem: nanoseconds, S3: milliseconds in listings and seconds when
	// opened, SFTP: seconds), so do not compare ModTimes across backends.
	ModTime time.Time
	// ETag is the object's content/version identity: the store's ETag or
	// generation where it has one, otherwise "{size}-{mtimeNano}" synthesized by
	// the backend (local filesystem, SFTP). It carries no quotes. Fold it into
	// dedup keys and skip-unchanged checks; do not treat it as a content hash.
	ETag string
}

// Reader lists and reads objects.
//
// Every key a Reader yields from List satisfies ValidateKey and does not end in
// "/", so any listed key can be passed straight to Open (and, by a consumer, used
// as a file name component) without further sanitizing. Objects that cannot meet
// that (folder placeholder keys such as "dir/", keys with ".." segments or control
// characters) are not listed.
type Reader interface {
	// List yields the objects whose key starts with prefix, in ascending key order
	// (byte-wise on the UTF-8 key), starting strictly after startAfter. The empty
	// string for either means no restriction. prefix is a literal string prefix,
	// not a path-boundary match: prefix "in/2026" matches "in/2026-12-19.csv".
	//
	// Listing streams: backends fetch one page (or directory) at a time and stop
	// as soon as the consumer stops ranging. A failure is yielded once as
	// (Object{}, err) and the iterator then ends. When ctx is cancelled the next
	// element yielded is (Object{}, an error wrapping ctx.Err()).
	//
	// The order is by key, not by modification time; a consumer that wants a
	// (modtime, key) cursor collects a bounded window from startAfter and sorts it.
	List(ctx context.Context, prefix, startAfter string) iter.Seq2[Object, error]

	// Open streams one object. The caller closes the body. The returned Object is
	// the same one a List would report for the version being read. A key that names
	// no object (including one that names only a directory or a prefix) returns an
	// error satisfying errors.Is(err, ErrNotFound); every other failure is returned
	// as the backend's own error, unretried.
	Open(ctx context.Context, key string) (io.ReadCloser, Object, error)
}

// DirLister is the optional second listing mode, implemented by backends that can
// list one directory level without walking below it (the local filesystem; S3 with
// Delimiter "/"). It is separate from Reader so existing Readers and callers are
// unaffected; use the package-level ListDir to call it with a fallback.
type DirLister interface {
	// ListDir yields the objects List would yield for the same prefix and startAfter
	// whose key has no "/" after prefix: the direct children of the "directory" the
	// prefix names, and, when prefix does not end in "/", of its parent whose names
	// start with the remainder (prefix "a/b" matches "a/b.csv", not "a/bc/x.csv" and
	// not "a/b/y.csv"). Sub-directories are not yielded and not entered, so the cost
	// does not depend on how much lies below them. Order, strictly-after startAfter,
	// page-by-page streaming, error and cancellation behavior are those of List, and
	// the keys obey the same ValidateKey rule.
	ListDir(ctx context.Context, prefix, startAfter string) iter.Seq2[Object, error]
}

// ListDir lists one directory level of r: through r's own ListDir when it implements
// DirLister, otherwise by filtering List. The fallback is correct but walks the whole
// subtree under prefix, so a caller that cares about that cost should check for
// DirLister itself.
func ListDir(ctx context.Context, r Reader, prefix, startAfter string) iter.Seq2[Object, error] {
	if d, isDirLister := r.(DirLister); isDirLister {
		return d.ListDir(ctx, prefix, startAfter)
	}
	return func(yield func(Object, error) bool) {
		for obj, err := range r.List(ctx, prefix, startAfter) {
			if err == nil {
				rest, isUnderPrefix := strings.CutPrefix(obj.Key, prefix)
				if !isUnderPrefix || strings.Contains(rest, "/") {
					continue
				}
			}
			if !yield(obj, err) {
				return
			}
		}
	}
}

// Writer stores and removes whole objects. It is separate from Reader so a
// consumer of a source it must not modify depends on Reader alone. Every backend
// in this repository implements both.
type Writer interface {
	// Put stores exactly size bytes of body at key, replacing any object there. A
	// reader never observes a partly written object, and a failed Put leaves what
	// was there before. A body holding fewer or more than size bytes is an error,
	// and a failure reading body is returned wrapped. The key must satisfy
	// ValidateObjectKey.
	Put(ctx context.Context, key string, body io.Reader, size int64) error
	// Delete removes the object at key. A key that names no object is not an error.
	Delete(ctx context.Context, key string) error
}

// ErrNotFound is returned (wrapped) by Open when the key names no object. It is
// the only sentinel a Reader promises; check it with errors.Is.
var ErrNotFound = errors.New("remote: object not found")

// ValidateKey reports why key cannot be an object key a Reader will serve: it is
// empty, is not valid UTF-8, contains a control character, or has a "." or ".."
// segment. Backends call it on Open so a key can never traverse out of the area a
// consumer scoped the Reader to.
func ValidateKey(key string) error {
	if key == "" {
		return errors.New("remote: empty key")
	}
	return validatePath(key)
}

// validatePath rejects what no object path may contain: invalid UTF-8, control
// characters (including NUL), and "." / ".." segments. It accepts the empty
// string and empty segments, which are meaningful in some callers.
func validatePath(p string) error {
	if !utf8.ValidString(p) {
		return fmt.Errorf("remote: %q is not valid UTF-8", p)
	}
	for _, r := range p {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("remote: %q contains a control character", p)
		}
	}
	for seg := range strings.SplitSeq(p, "/") {
		if seg == "." || seg == ".." {
			return fmt.Errorf("remote: %q contains a %q segment", p, seg)
		}
	}
	return nil
}
