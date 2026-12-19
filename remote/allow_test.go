package remote_test

import (
	"errors"
	"testing"

	"github.com/rowpipe/rowpipe/remote"
)

func TestAllowPrefixes(t *testing.T) {
	allow := remote.AllowPrefixes{
		"s3://data/tenant1/",
		"s3://data/shared",
		"s3://wholebucket",
		"gs://exports/",
		"sftp://partner.example.com/inbound/",
		"sftp://svc@other.example.com:2222/drop",
		"file:///srv/imports/",
	}
	if err := allow.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, uri := range []string{
		"s3://data/tenant1/a.csv",
		"s3://data/tenant1/deep/er/a.csv",
		"s3://data/tenant1//a.csv", // literal "//" is still under "tenant1/"
		"s3://data/tenant1/",
		"s3://data/shared",
		"s3://data/shared/x.csv",
		"s3://wholebucket/anything/at/all",
		"s3://wholebucket",
		"gs://exports/2026/a.parquet",
		"sftp://partner.example.com/inbound/a.csv",
		"sftp://PARTNER.example.com:22/inbound/a.csv", // case-insensitive host, default port
		"sftp://svc@other.example.com:2222/drop/a.csv",
		"sftp://svc@other.example.com:2222/drop",
		"file:///srv/imports/a.csv",
		"s3://data/tenant1/a%20b.csv",
	} {
		if err := allow.Check(uri); err != nil {
			t.Errorf("Check(%q) = %v, want allowed", uri, err)
		}
	}
	for _, c := range []struct{ uri, why string }{
		{"s3://data/tenant10/a.csv", "key prefix not on a path boundary (entry ends with /)"},
		{"s3://data/tenant1", "the bare name is not below tenant1/"},
		{"s3://data/Tenant1/a.csv", "keys are case-sensitive"},
		{"s3://data/shared-secret/a.csv", "entry without a slash still stops at a path boundary"},
		{"s3://data/sharedx", "likewise"},
		{"s3://data-other/tenant1/a.csv", "bucket that merely starts with an allowed bucket name"},
		{"s3://dat/tenant1/a.csv", "bucket that is a prefix of the allowed one"},
		{"s3://DATA/tenant1/a.csv", "bucket names compare exactly"},
		{"s3://wholebucket2/x", "bucket-wide entry does not cover a longer bucket name"},
		{"s3://data/tenant1/../tenant2/a.csv", "dot-dot"},
		{"s3://data/tenant1/%2e%2e/tenant2/a.csv", "escaped dot-dot"},
		{"s3://data/tenant1/%2E%2E%2Ftenant2/a.csv", "escaped dot-dot with escaped slash"},
		{"s3://data/tenant1/./a.csv", "dot segment"},
		{"s3://data//tenant1/a.csv", "leading empty segment is a different key"},
		{"s3://data/tenant1/a.csv?x=1", "query"},
		{"s3://user@data/tenant1/a.csv", "userinfo"},
		{"gs://data/tenant1/a.csv", "same bucket name, different scheme"},
		{"gs://exports2/a", "other bucket"},
		{"sftp://partner.example.com.evil.net/inbound/a.csv", "host that starts with the allowed host"},
		{"sftp://evil.partner.example.com/inbound/a.csv", "host that ends with the allowed host"},
		{"sftp://partner.example.com:2222/inbound/a.csv", "other port"},
		{"sftp://root@partner.example.com/inbound/a.csv", "entry names no user, URI picks one"},
		{"sftp://other@other.example.com:2222/drop/a.csv", "different user"},
		{"sftp://other.example.com:2222/drop/a.csv", "entry pins a user, URI names none"},
		{"sftp://svc@other.example.com/drop/a.csv", "default port is not 2222"},
		{"sftp://svc@other.example.com:2222/dropbox/a.csv", "not on a path boundary"},
		{"sftp://partner.example.com/inbound", "the directory itself is not below inbound/"},
		{"sftp://partner.example.com/inbound/../etc/passwd", "dot-dot"},
		{"file:///srv/imports/../secrets", "dot-dot"},
		{"file:///srv/imports2/a.csv", "not on a path boundary"},
		{"/srv/imports/../etc/passwd", "bare path dot-dot"},
		{"srv/imports/a.csv", "relative local path"},
		{"imports/a.csv", "relative local path"},
		{"http://data/tenant1/a.csv", "unsupported scheme"},
		{"", "empty"},
	} {
		if err := allow.Check(c.uri); err == nil {
			t.Errorf("Check(%q) allowed (%s)", c.uri, c.why)
		}
	}
}

func TestAllowPrefixesBareLocalPath(t *testing.T) {
	allow := remote.AllowPrefixes{"/srv/imports"}
	for _, ok := range []string{"/srv/imports", "/srv/imports/a.csv", "file:///srv/imports/x/y.csv"} {
		if err := allow.Check(ok); err != nil {
			t.Errorf("Check(%q) = %v", ok, err)
		}
	}
	for _, bad := range []string{"/srv/imports2", "/srv", "/srv/imports/../x"} {
		if err := allow.Check(bad); err == nil {
			t.Errorf("Check(%q) allowed", bad)
		}
	}
}

func TestAllowPrefixesFailClosed(t *testing.T) {
	for _, allow := range []remote.AllowPrefixes{nil, {}} {
		for _, uri := range []string{"s3://data/x", "file:///x", "", "garbage"} {
			err := allow.Check(uri)
			if err == nil {
				t.Errorf("empty allow-list allowed %q", uri)
			}
		}
		if err := allow.Check("s3://data/x"); !errors.Is(err, remote.ErrNotAllowed) {
			t.Errorf("empty list error = %v, want ErrNotAllowed", err)
		}
	}
	// An entry that does not parse matches nothing, and Validate says so.
	bad := remote.AllowPrefixes{"s3://", "ftp://x/y", "relative/dir", "s3://data/../x"}
	for _, uri := range []string{"s3://data/x", "ftp://x/y/z", "relative/dir/a", "s3://data/y"} {
		if err := bad.Check(uri); err == nil {
			t.Errorf("list of invalid entries allowed %q", uri)
		}
	}
	for _, e := range bad {
		if err := (remote.AllowPrefixes{e}).Validate(); err == nil {
			t.Errorf("Validate accepted entry %q", e)
		}
	}
	if err := (remote.AllowPrefixes{"s3://data/x"}).Check("s3://data/../x"); !errors.Is(err, remote.ErrInvalidURI) {
		t.Errorf("unparseable URI error = %v, want ErrInvalidURI", err)
	}
	if err := (remote.AllowPrefixes{"s3://data/x"}).Check("s3://data/y"); !errors.Is(err, remote.ErrNotAllowed) {
		t.Errorf("denied URI error = %v, want ErrNotAllowed", err)
	}
}

func TestAllowErrorOmitsUser(t *testing.T) {
	err := remote.AllowPrefixes{"sftp://host/in/"}.Check("sftp://alice@host/in/x")
	if err == nil || !errors.Is(err, remote.ErrNotAllowed) {
		t.Fatalf("err = %v", err)
	}
}
