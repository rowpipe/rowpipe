package remote

import (
	"errors"
	"fmt"
	"strings"
)

// ErrNotAllowed is returned (wrapped) by AllowPrefixes.Check when a URI is not
// covered by the list. A URI that does not parse yields ErrInvalidURI instead; both
// mean deny.
var ErrNotAllowed = errors.New("remote: URI not allowed")

// AllowPrefixes is an allow-list of locations, each written as a URI in the form
// ParseURI accepts. A consumer applies Check before touching a URI it did not write
// itself (a tenant-supplied import URL); an operator-written URI needs no check.
//
// An entry matches a URI when all of these hold:
//
//   - the scheme is equal;
//   - the bucket (s3, gs; case-sensitive) or the host (sftp; case-insensitive,
//     default port 22) is equal as a whole string, so "s3://data/" never covers
//     bucket "data-other";
//   - the SFTP user name is equal (an entry without one only matches URIs without
//     one, so a caller cannot pick a different account);
//   - the key is the entry's key or lies below it, on a path boundary: entry key
//     "tenant1/" covers "tenant1/a.csv" but neither "tenant10/a.csv" nor "tenant1";
//     entry key "tenant1" (no trailing slash) covers "tenant1" and "tenant1/...",
//     never "tenant10". An empty key ("s3://data/") covers the whole bucket.
//
// Matching is lexical on a parsed URI that has no "." or ".." segment (ParseURI
// refuses them, after percent-decoding), so path tricks cannot escape an entry. It
// does not resolve symlinks on a local path. A local path must be absolute to be
// allowed. The zero value and an empty list allow nothing (fail closed), and an
// entry that does not parse matches nothing; Validate reports such entries.
type AllowPrefixes []string

// Validate returns the first entry that does not parse, so a bad configuration is
// caught at startup instead of silently allowing less than intended.
func (a AllowPrefixes) Validate() error {
	for _, entry := range a {
		u, err := ParseURI(entry)
		if err != nil {
			return fmt.Errorf("allow-list entry %q: %w", entry, err)
		}
		if u.Scheme == SchemeFile && !strings.HasPrefix(u.Key, "/") {
			return fmt.Errorf("allow-list entry %q: a local path must be absolute", entry)
		}
	}
	return nil
}

// Check returns nil when uri is allowed. It returns an error wrapping
// ErrNotAllowed when no entry covers it, or one wrapping ErrInvalidURI when uri does
// not parse; callers should deny on any non-nil error.
func (a AllowPrefixes) Check(uri string) error {
	if len(a) == 0 {
		return fmt.Errorf("%w: the allow-list is empty", ErrNotAllowed)
	}
	u, err := ParseURI(uri)
	if err != nil {
		return err
	}
	if u.Scheme == SchemeFile && !strings.HasPrefix(u.Key, "/") {
		return fmt.Errorf("%w: a local path must be absolute", ErrNotAllowed)
	}
	for _, entry := range a {
		e, err := ParseURI(entry)
		if err != nil {
			continue
		}
		if isCoveredBy(u, e) {
			return nil
		}
	}
	return fmt.Errorf("%w: %s", ErrNotAllowed, redactForError(u))
}

// redactForError names the location without its user, so an error that reaches a
// log or a tenant says what was refused but nothing more.
func redactForError(u URI) string {
	u.User = ""
	return u.String()
}

// isCoveredBy reports whether entry allows u, per the rules on AllowPrefixes.
func isCoveredBy(u, entry URI) bool {
	if entry.Scheme != u.Scheme || entry.User != u.User {
		return false
	}
	switch u.Scheme {
	case SchemeSFTP:
		if entry.Host != u.Host || effectivePort(entry) != effectivePort(u) {
			return false
		}
	case SchemeFile:
		if !strings.HasPrefix(entry.Key, "/") {
			return false
		}
	default:
		if entry.Host != u.Host {
			return false
		}
	}
	return isKeyUnder(entry.Key, u.Key)
}

func effectivePort(u URI) string {
	if u.Port == "" {
		return "22"
	}
	return u.Port
}

// isKeyUnder reports whether key lies at or below dir on a path boundary.
func isKeyUnder(dir, key string) bool {
	switch {
	case dir == "":
		return true
	case strings.HasSuffix(dir, "/"):
		return strings.HasPrefix(key, dir)
	default:
		return key == dir || strings.HasPrefix(key, dir+"/")
	}
}
