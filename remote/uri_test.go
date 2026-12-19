package remote_test

import (
	"errors"
	"testing"

	"github.com/rowpipe/rowpipe/remote"
)

func TestParseURI(t *testing.T) {
	for _, c := range []struct {
		in   string
		want remote.URI
	}{
		{"s3://data/tenant1/a.csv", remote.URI{Scheme: "s3", Host: "data", Key: "tenant1/a.csv"}},
		{"s3://data", remote.URI{Scheme: "s3", Host: "data"}},
		{"s3://data/", remote.URI{Scheme: "s3", Host: "data"}},
		{"S3://Data.Bucket_1/a%20b/c+d.csv", remote.URI{Scheme: "s3", Host: "Data.Bucket_1", Key: "a b/c+d.csv"}},
		{"s3://data//lead.csv", remote.URI{Scheme: "s3", Host: "data", Key: "/lead.csv"}},
		{"gs://bkt/dir/", remote.URI{Scheme: "gs", Host: "bkt", Key: "dir/"}},
		{"sftp://host.example.com/in/a.csv", remote.URI{Scheme: "sftp", Host: "host.example.com", Key: "/in/a.csv"}},
		{"sftp://Alice@HOST:2222/in", remote.URI{Scheme: "sftp", User: "Alice", Host: "host", Port: "2222", Key: "/in"}},
		{"sftp://host", remote.URI{Scheme: "sftp", Host: "host", Key: "/"}},
		{"file:///data/in/a.csv", remote.URI{Scheme: "file", Key: "/data/in/a.csv"}},
		{"file://localhost/data", remote.URI{Scheme: "file", Key: "/data"}},
		{"/data/in/a.csv", remote.URI{Scheme: "file", Key: "/data/in/a.csv"}},
		{"in/a.csv", remote.URI{Scheme: "file", Key: "in/a.csv"}},
		{"/data/a://b", remote.URI{Scheme: "file", Key: "/data/a://b"}},
	} {
		got, err := remote.ParseURI(c.in)
		if err != nil {
			t.Errorf("ParseURI(%q): %v", c.in, err)
			continue
		}
		if got != c.want {
			t.Errorf("ParseURI(%q) = %+v, want %+v", c.in, got, c.want)
		}
	}
}

func TestParseURIRejects(t *testing.T) {
	for _, in := range []string{
		"",
		"http://host/x", "ftp://host/x", "az://c/x", "://x",
		"s3:///key",            // no bucket
		"s3://bucket:80/key",   // port on a bucket
		"s3://user@bucket/key", // userinfo on a bucket
		"s3://bu cket/key",
		"s3://[::1]/key",
		"s3://da%74a/key",         // escaped host
		"s3://data/a?versionId=1", // query
		"s3://data/a#frag",
		"s3://data/a/../b",
		"s3://data/a/./b",
		"s3://data/a/%2e%2e/b", // escaped dot-dot
		"s3://data/a/%2E%2E",
		"s3://data/..",
		"s3://data/a%00b", // NUL
		"s3://data/a%0ab", // newline
		"s3://data/%ff",   // invalid UTF-8
		"s3://data/%zz",
		"sftp:///path",       // no host
		"sftp://u:pw@host/x", // password in URI
		"sftp://host:0/x", "sftp://host:99999/x", "sftp://host:abc/x",
		"sftp://host/a/../b",
		"file://otherhost/x",
		"file:relative",
		"file:///a/../b",
		"/data/../etc/passwd",
		"../x",
		"in/./x",
		"/data/\x00",
	} {
		_, err := remote.ParseURI(in)
		if err == nil {
			t.Errorf("ParseURI(%q) succeeded", in)
		} else if !errors.Is(err, remote.ErrInvalidURI) {
			t.Errorf("ParseURI(%q) error %v does not wrap ErrInvalidURI", in, err)
		}
	}
}

func TestURIStringRoundTrip(t *testing.T) {
	for _, in := range []string{
		"s3://data/tenant1/a b+c.csv",
		"s3://data/",
		"gs://bkt/dir/x.csv",
		"sftp://alice@host:2222/in/a.csv",
		"sftp://host/",
		"file:///data/in/a b.csv",
		"in/a.csv",
	} {
		u, err := remote.ParseURI(in)
		if err != nil {
			t.Fatalf("ParseURI(%q): %v", in, err)
		}
		back, err := remote.ParseURI(u.String())
		if err != nil || back != u {
			t.Errorf("%q -> %q -> %+v (%v), want %+v", in, u.String(), back, err, u)
		}
	}
}

func TestValidateKey(t *testing.T) {
	for _, ok := range []string{"a", "a/b.csv", "a b", "a//b", "/lead", "trail/", "..a", "a..", "a.b", ".hidden", "é"} {
		if err := remote.ValidateKey(ok); err != nil {
			t.Errorf("ValidateKey(%q): %v", ok, err)
		}
	}
	for _, bad := range []string{"", ".", "..", "a/..", "../a", "a/./b", "a\x00", "a\nb", "a\x7f", "\xff"} {
		if err := remote.ValidateKey(bad); err == nil {
			t.Errorf("ValidateKey(%q) succeeded", bad)
		}
	}
}
