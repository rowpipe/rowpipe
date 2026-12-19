package remote

import (
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

// ErrInvalidURI is returned (wrapped) for a string ParseURI rejects.
var ErrInvalidURI = errors.New("remote: invalid URI")

// URI schemes ParseURI understands.
const (
	SchemeS3   = "s3"
	SchemeGCS  = "gs"
	SchemeSFTP = "sftp"
	SchemeFile = "file"
)

// URI is a parsed location: a bucket and key, an SFTP host and path, or a local
// path.
type URI struct {
	// Scheme is one of SchemeS3, SchemeGCS, SchemeSFTP, SchemeFile, lower case.
	Scheme string
	// User is the SFTP user name; empty for every other scheme.
	User string
	// Host is the bucket (s3, gs; case preserved), the host name (sftp; lower
	// case, no port), or empty (file).
	Host string
	// Port is the explicit SFTP port, or empty.
	Port string
	// Key is the object key for s3 and gs (no leading slash, may be empty for a
	// whole bucket), and the path for sftp and file (sftp: always absolute; file:
	// as written, so a bare relative path stays relative).
	Key string
}

// ParseURI parses an s3://bucket/key, gs://bucket/key, sftp://[user@]host[:port]/path
// or file:///path URI, or a bare local path ("/data/in", "in/x.csv"; no scheme).
//
// The parse is strict because its result feeds access control (see AllowPrefixes):
// any query or fragment, userinfo other than an SFTP user name, port on a bucket,
// control character, invalid UTF-8, or "." / ".." path segment is an error, as is
// anything unrecognized. Percent-escapes are decoded before those checks, so
// "%2e%2e" is a ".." segment. Keys containing "?", "#" or "%" must be written
// percent-encoded. Paths are never cleaned: "a//b" stays "a//b".
func ParseURI(raw string) (URI, error) {
	if raw == "" {
		return URI{}, fmt.Errorf("%w: empty", ErrInvalidURI)
	}
	if !strings.Contains(raw, "://") && !strings.HasPrefix(raw, "file:") {
		return parseBarePath(raw)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return URI{}, fmt.Errorf("%w: %v", ErrInvalidURI, err)
	}
	if u.Scheme == "" {
		// "://" appears only inside a path ("/data/a://b").
		return parseBarePath(raw)
	}
	if u.Opaque != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return URI{}, fmt.Errorf("%w: %q has a query, fragment or opaque part", ErrInvalidURI, raw)
	}
	out := URI{Scheme: strings.ToLower(u.Scheme)}
	switch out.Scheme {
	case SchemeS3, SchemeGCS:
		if u.User != nil || u.Port() != "" {
			return URI{}, fmt.Errorf("%w: %q: a bucket URI takes no user or port", ErrInvalidURI, raw)
		}
		if err := validateBucket(u.Host); err != nil {
			return URI{}, fmt.Errorf("%w: %q: %v", ErrInvalidURI, raw, err)
		}
		out.Host = u.Host
		out.Key = strings.TrimPrefix(u.Path, "/")
	case SchemeSFTP:
		if u.User != nil {
			if _, hasPassword := u.User.Password(); hasPassword {
				return URI{}, fmt.Errorf("%w: %q: passwords do not belong in a URI", ErrInvalidURI, raw)
			}
			out.User = u.User.Username()
		}
		if u.Hostname() == "" {
			return URI{}, fmt.Errorf("%w: %q: no host", ErrInvalidURI, raw)
		}
		out.Host = strings.ToLower(u.Hostname())
		if port := u.Port(); port != "" {
			if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
				return URI{}, fmt.Errorf("%w: %q: bad port", ErrInvalidURI, raw)
			}
			out.Port = port
		}
		out.Key = u.Path
		if out.Key == "" {
			out.Key = "/"
		}
	case SchemeFile:
		if u.User != nil || u.Port() != "" || (u.Host != "" && u.Host != "localhost") {
			return URI{}, fmt.Errorf("%w: %q: a file URI names no host", ErrInvalidURI, raw)
		}
		if u.Path == "" {
			return URI{}, fmt.Errorf("%w: %q: no path", ErrInvalidURI, raw)
		}
		out.Key = u.Path
	default:
		return URI{}, fmt.Errorf("%w: unsupported scheme %q", ErrInvalidURI, u.Scheme)
	}
	if err := validatePath(out.Key); err != nil {
		return URI{}, fmt.Errorf("%w: %q: %v", ErrInvalidURI, raw, err)
	}
	return out, nil
}

func parseBarePath(raw string) (URI, error) {
	if err := validatePath(raw); err != nil {
		return URI{}, fmt.Errorf("%w: %v", ErrInvalidURI, err)
	}
	return URI{Scheme: SchemeFile, Key: raw}, nil
}

// validateBucket accepts the characters S3 and GCS bucket names are made of, and
// nothing else, so a host such as "data:80", "da ta" or "data@x" cannot parse as a
// bucket that an allow-list entry would then compare against.
func validateBucket(name string) error {
	if name == "" {
		return errors.New("no bucket")
	}
	for i := range len(name) {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '_', c == '.':
		default:
			return fmt.Errorf("bucket %q has an invalid character", name)
		}
	}
	return nil
}

// String renders the URI in the form ParseURI accepts. A bare relative file path
// renders as itself.
func (u URI) String() string {
	switch u.Scheme {
	case SchemeS3, SchemeGCS:
		return (&url.URL{Scheme: u.Scheme, Host: u.Host, Path: "/" + u.Key}).String()
	case SchemeSFTP:
		host := u.Host
		if u.Port != "" {
			host += ":" + u.Port
		}
		out := &url.URL{Scheme: u.Scheme, Host: host, Path: u.Key}
		if u.User != "" {
			out.User = url.User(u.User)
		}
		return out.String()
	case SchemeFile:
		if strings.HasPrefix(u.Key, "/") {
			return (&url.URL{Scheme: SchemeFile, Path: u.Key}).String()
		}
		return u.Key
	}
	return ""
}
