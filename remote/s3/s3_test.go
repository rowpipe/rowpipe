package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/rowpipe/rowpipe/remote"
)

func fakeStore(t *testing.T, f *fakeS3, endpoint string, mutate func(*Config)) *Store {
	t.Helper()
	cfg := Config{
		Bucket:          f.bucket,
		Endpoint:        endpoint,
		PathStyle:       true,
		AccessKeyID:     "AKIDTEST",
		SecretAccessKey: "secret",
	}
	if mutate != nil {
		mutate(&cfg)
	}
	s, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func listKeys(t *testing.T, s *Store, prefix, after string) []string {
	t.Helper()
	var keys []string
	for o, err := range s.List(t.Context(), prefix, after) {
		if err != nil {
			t.Fatalf("List(%q, %q): %v", prefix, after, err)
		}
		keys = append(keys, o.Key)
	}
	return keys
}

func TestListPagesLazilyAndResumes(t *testing.T) {
	f, srv := newFakeS3(t, "bkt", "k1", "k2", "k3", "k4", "k5", "k6", "k7")
	s := fakeStore(t, f, srv.URL, func(c *Config) { c.PageSize = 3 })

	if got := listKeys(t, s, "", ""); !slices.Equal(got, []string{"k1", "k2", "k3", "k4", "k5", "k6", "k7"}) {
		t.Errorf("List = %q", got)
	}
	reqs := f.requests()
	if len(reqs) != 3 {
		t.Fatalf("7 keys at page size 3 took %d requests, want 3", len(reqs))
	}
	if reqs[0].query.Get("max-keys") != "3" || reqs[0].query.Get("list-type") != "2" || reqs[0].query.Get("continuation-token") != "" {
		t.Errorf("first request query = %v", reqs[0].query)
	}
	if reqs[1].query.Get("continuation-token") == "" || reqs[2].query.Get("continuation-token") == "" {
		t.Errorf("later pages carry no continuation token: %v / %v", reqs[1].query, reqs[2].query)
	}

	// startAfter goes on the first request only; the token carries the position after.
	f.mu.Lock()
	f.reqs = nil
	f.mu.Unlock()
	if got := listKeys(t, s, "", "k2"); !slices.Equal(got, []string{"k3", "k4", "k5", "k6", "k7"}) {
		t.Errorf("List after k2 = %q", got)
	}
	reqs = f.requests()
	if len(reqs) != 2 || reqs[0].query.Get("start-after") != "k2" || reqs[1].query.Has("start-after") {
		t.Errorf("start-after handling wrong: %d requests, queries %v", len(reqs), queriesOf(reqs))
	}

	// A consumer that stops early must not cost the remaining pages.
	f.mu.Lock()
	f.reqs = nil
	f.mu.Unlock()
	n := 0
	for _, err := range s.List(t.Context(), "", "") {
		if err != nil {
			t.Fatal(err)
		}
		if n++; n == 2 {
			break
		}
	}
	if got := len(f.requests()); got != 1 {
		t.Errorf("breaking after 2 of the first page's 3 objects took %d requests, want 1", got)
	}
}

func queriesOf(reqs []recordedRequest) []string {
	out := make([]string, len(reqs))
	for i, r := range reqs {
		out[i] = r.query.Encode()
	}
	return out
}

func TestListCorrectsServerThatIgnoresStartAfter(t *testing.T) {
	f, srv := newFakeS3(t, "bkt", "k1", "k2", "k3", "k4")
	f.ignoreStartAfter = true
	s := fakeStore(t, f, srv.URL, nil)
	if got := listKeys(t, s, "", "k2"); !slices.Equal(got, []string{"k3", "k4"}) {
		t.Errorf("List after k2 = %q, want [k3 k4]", got)
	}
}

func TestListKeyEncoding(t *testing.T) {
	keys := []string{"a b.csv", "a+b.csv", "100%.csv", "dir/é.csv", "q?x=1&y.csv"}
	for _, raw := range []bool{false, true} {
		f, srv := newFakeS3(t, "bkt", keys...)
		f.rawKeys = raw
		s := fakeStore(t, f, srv.URL, nil)
		want := slices.Sorted(slices.Values(keys))
		if got := listKeys(t, s, "", ""); !slices.Equal(got, want) {
			t.Errorf("server honours encoding-type=%v: List = %q, want %q", !raw, got, want)
		}
	}
}

func TestListSkipsKeysThatCannotBeAddressed(t *testing.T) {
	f, srv := newFakeS3(t, "bkt", "dir/", "ok.csv", "a/../b.csv", "ctl\x01.csv", "./x.csv", "a/ok2.csv")
	s := fakeStore(t, f, srv.URL, nil)
	if got := listKeys(t, s, "", ""); !slices.Equal(got, []string{"a/ok2.csv", "ok.csv"}) {
		t.Errorf("List = %q, want only the addressable keys", got)
	}
}

func TestPrefixScopesTheStore(t *testing.T) {
	f, srv := newFakeS3(t, "bkt", "tenant1/a.csv", "tenant1/dir/b.csv", "tenant10/x.csv", "other.csv")
	s := fakeStore(t, f, srv.URL, func(c *Config) { c.Prefix = "tenant1" })

	if got := listKeys(t, s, "", ""); !slices.Equal(got, []string{"a.csv", "dir/b.csv"}) {
		t.Errorf("List = %q", got)
	}
	if got := listKeys(t, s, "dir/", ""); !slices.Equal(got, []string{"dir/b.csv"}) {
		t.Errorf("List(dir/) = %q", got)
	}
	if got := listKeys(t, s, "", "a.csv"); !slices.Equal(got, []string{"dir/b.csv"}) {
		t.Errorf("List after a.csv = %q", got)
	}
	reqs := f.requests()
	if p := reqs[0].query.Get("prefix"); p != "tenant1/" {
		t.Errorf("listing sent prefix %q, want tenant1/ (never the bare tenant1, which would cover tenant10)", p)
	}
	if p := reqs[1].query.Get("prefix"); p != "tenant1/dir/" {
		t.Errorf("prefixed listing sent %q", p)
	}
	if a := reqs[2].query.Get("start-after"); a != "tenant1/a.csv" {
		t.Errorf("start-after sent %q", a)
	}

	rc, obj, err := s.Open(t.Context(), "a.csv")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(rc)
	rc.Close()
	if string(body) != "body of tenant1/a.csv" || obj.Key != "a.csv" || obj.Size != int64(len(body)) {
		t.Errorf("Open(a.csv) = %q, %+v", body, obj)
	}
	for _, key := range []string{"../other.csv", "dir/../../other.csv"} {
		if _, _, err := s.Open(t.Context(), key); err == nil || errors.Is(err, remote.ErrNotFound) {
			t.Errorf("Open(%q) = %v, want a rejection", key, err)
		}
	}
	for _, r := range f.requests() {
		if strings.Contains(r.path, "other.csv") {
			t.Errorf("a request left the prefix: %s", r.path)
		}
	}
	if _, _, err := s.Open(t.Context(), "other.csv"); !errors.Is(err, remote.ErrNotFound) {
		t.Errorf("Open of a key outside the prefix = %v, want ErrNotFound", err)
	}
}

func TestOpenErrorsAreNotRetried(t *testing.T) {
	for _, c := range []struct {
		name         string
		status       int
		code         string
		wantNotFound bool
	}{
		{"no such key", 404, "NoSuchKey", true},
		{"bare 404", 404, "", true},
		{"no such bucket", 404, "NoSuchBucket", false},
		{"internal error", 500, "InternalError", false},
		{"slow down", 503, "SlowDown", false},
		{"forbidden", 403, "AccessDenied", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			f, srv := newFakeS3(t, "bkt")
			f.failStatus, f.failCode = c.status, c.code
			s := fakeStore(t, f, srv.URL, nil)
			rc, _, err := s.Open(t.Context(), "k.csv")
			if rc != nil {
				rc.Close()
			}
			if err == nil {
				t.Fatal("Open succeeded")
			}
			if errors.Is(err, remote.ErrNotFound) != c.wantNotFound {
				t.Errorf("errors.Is(ErrNotFound) = %v, want %v (err: %v)", !c.wantNotFound, c.wantNotFound, err)
			}
			if n := len(f.requests()); n != 1 {
				t.Errorf("Open made %d requests, want exactly 1 (no hidden retries)", n)
			}
		})
	}

	// List fails the same way: one request, one error element, then the end.
	f, srv := newFakeS3(t, "bkt")
	f.failStatus, f.failCode = 503, "SlowDown"
	s := fakeStore(t, f, srv.URL, nil)
	var errs, objs int
	for _, err := range s.List(t.Context(), "", "") {
		if err != nil {
			errs++
		} else {
			objs++
		}
	}
	if errs != 1 || objs != 0 || len(f.requests()) != 1 {
		t.Errorf("failing List: %d errors, %d objects, %d requests; want 1, 0, 1", errs, objs, len(f.requests()))
	}
}

func TestOpenReturnsObjectDescription(t *testing.T) {
	f, srv := newFakeS3(t, "bkt", "k.csv")
	s := fakeStore(t, f, srv.URL, nil)
	rc, obj, err := s.Open(t.Context(), "k.csv")
	if err != nil {
		t.Fatal(err)
	}
	rc.Close()
	var listed remote.Object
	for o, err := range s.List(t.Context(), "", "") {
		if err != nil {
			t.Fatal(err)
		}
		listed = o
	}
	if obj.Key != "k.csv" || obj.Size != int64(len("body of k.csv")) || obj.ETag == "" || strings.Contains(obj.ETag, `"`) {
		t.Errorf("Open object = %+v", obj)
	}
	if obj.ETag != listed.ETag || obj.Size != listed.Size || !obj.ModTime.Equal(listed.ModTime) {
		t.Errorf("Open %+v and List %+v disagree", obj, listed)
	}
}

func TestRequestsAreRCompatibleAndSigned(t *testing.T) {
	f, srv := newFakeS3(t, "bkt", "k.csv")
	for _, c := range []struct{ region, wantScope string }{
		{"", "/us-east-1/s3/"},
		{"auto", "/auto/s3/"},
		{"ap-northeast-1", "/ap-northeast-1/s3/"},
	} {
		s := fakeStore(t, f, srv.URL, func(cfg *Config) { cfg.Region = c.region })
		rc, _, err := s.Open(t.Context(), "k.csv")
		if err != nil {
			t.Fatal(err)
		}
		rc.Close()
		for range s.List(t.Context(), "", "") {
		}
		for _, r := range f.requests() {
			if auth := r.header.Get("Authorization"); !strings.Contains(auth, "Credential=AKIDTEST/") || !strings.Contains(auth, c.wantScope) {
				t.Errorf("region %q: Authorization %q lacks the static key or scope %s", c.region, auth, c.wantScope)
			}
			// WhenSupported would add checksum-mode on reads and CRC trailers on writes;
			// R2 and its emulator reject them.
			if v := r.header.Get("X-Amz-Checksum-Mode"); v != "" {
				t.Errorf("%s %s sent x-amz-checksum-mode=%s", r.method, r.path, v)
			}
			if !strings.HasPrefix(r.path, "/bkt") {
				t.Errorf("not path-style: %s", r.path)
			}
		}
		f.mu.Lock()
		f.reqs = nil
		f.mu.Unlock()
	}
}

func TestCredentialSources(t *testing.T) {
	f, srv := newFakeS3(t, "bkt", "k.csv")
	use := func(t *testing.T, s *Store) string {
		t.Helper()
		f.mu.Lock()
		f.reqs = nil
		f.mu.Unlock()
		rc, _, err := s.Open(t.Context(), "k.csv")
		if err != nil {
			t.Fatal(err)
		}
		rc.Close()
		return f.requests()[0].header.Get("Authorization")
	}

	t.Run("provider wins over static pair", func(t *testing.T) {
		s := fakeStore(t, f, srv.URL, func(c *Config) {
			c.Credentials = aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
				return aws.Credentials{AccessKeyID: "AKIDPROVIDER", SecretAccessKey: "p"}, nil
			})
		})
		if auth := use(t, s); !strings.Contains(auth, "Credential=AKIDPROVIDER/") {
			t.Errorf("Authorization = %q", auth)
		}
	})

	t.Run("session token", func(t *testing.T) {
		s := fakeStore(t, f, srv.URL, func(c *Config) { c.SessionToken = "tok" })
		use(t, s)
		if got := f.requests()[0].header.Get("X-Amz-Security-Token"); got != "tok" {
			t.Errorf("X-Amz-Security-Token = %q", got)
		}
	})

	t.Run("default chain", func(t *testing.T) {
		t.Setenv("AWS_ACCESS_KEY_ID", "AKIDFROMCHAIN")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "chain-secret")
		t.Setenv("AWS_SESSION_TOKEN", "")
		t.Setenv("AWS_REGION", "eu-west-3")
		t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
		t.Setenv("AWS_CONFIG_FILE", "/nonexistent/aws-config")
		t.Setenv("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent/aws-credentials")
		s, err := New(t.Context(), Config{Bucket: "bkt", Endpoint: srv.URL, PathStyle: true})
		if err != nil {
			t.Fatal(err)
		}
		auth := use(t, s)
		if !strings.Contains(auth, "Credential=AKIDFROMCHAIN/") || !strings.Contains(auth, "/eu-west-3/s3/") {
			t.Errorf("Authorization = %q, want the chain's key and region", auth)
		}
	})
}

func TestNewValidatesConfig(t *testing.T) {
	good := Config{Bucket: "b", Endpoint: "http://127.0.0.1:9", AccessKeyID: "k", SecretAccessKey: "s"}
	if _, err := New(t.Context(), good); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*Config){
		"no bucket":          func(c *Config) { c.Bucket = "" },
		"slash in bucket":    func(c *Config) { c.Bucket = "b/x" },
		"key without secret": func(c *Config) { c.SecretAccessKey = "" },
		"secret without key": func(c *Config) { c.AccessKeyID = "" },
		"endpoint no scheme": func(c *Config) { c.Endpoint = "127.0.0.1:3527/cdn-cgi/local/r2/s3" },
		"endpoint ftp":       func(c *Config) { c.Endpoint = "ftp://host" },
		"endpoint no host":   func(c *Config) { c.Endpoint = "http://" },
		"negative page size": func(c *Config) { c.PageSize = -1 },
		"page size too big":  func(c *Config) { c.PageSize = 1001 },
		"dot-dot prefix":     func(c *Config) { c.Prefix = "a/../b" },
	} {
		cfg := good
		mutate(&cfg)
		if _, err := New(t.Context(), cfg); err == nil {
			t.Errorf("%s: New succeeded", name)
		}
	}
	// A pair, or a provider alone, is enough; both a bare provider and the chain need no pair.
	cfg := Config{Bucket: "b", Credentials: aws.AnonymousCredentials{}}
	if _, err := New(t.Context(), cfg); err != nil {
		t.Errorf("provider-only config: %v", err)
	}
}

func TestListContextErrors(t *testing.T) {
	f, srv := newFakeS3(t, "bkt", "k1", "k2", "k3", "k4")
	s := fakeStore(t, f, srv.URL, func(c *Config) { c.PageSize = 2 })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var got []error
	for _, err := range s.List(ctx, "", "") {
		got = append(got, err)
	}
	if len(got) != 1 || !errors.Is(got[0], context.Canceled) {
		t.Errorf("cancelled List yielded %v", got)
	}
	if len(f.requests()) != 0 {
		t.Errorf("cancelled List still sent %d requests", len(f.requests()))
	}
}

func dirKeys(t *testing.T, s *Store, prefix, after string) []string {
	t.Helper()
	var keys []string
	for o, err := range s.ListDir(t.Context(), prefix, after) {
		if err != nil {
			t.Fatalf("ListDir(%q, %q): %v", prefix, after, err)
		}
		keys = append(keys, o.Key)
	}
	return keys
}

func TestListDirSendsDelimiterAndSkipsCommonPrefixes(t *testing.T) {
	f, srv := newFakeS3(t, "bkt", "a.csv", "a/b.csv", "a/bc/x.csv", "a/b/y.csv", "z.csv")
	s := fakeStore(t, f, srv.URL, nil)

	if got := dirKeys(t, s, "", ""); !slices.Equal(got, []string{"a.csv", "z.csv"}) {
		t.Errorf("ListDir(\"\") = %q", got)
	}
	if got := dirKeys(t, s, "a/b", ""); !slices.Equal(got, []string{"a/b.csv"}) {
		t.Errorf("ListDir(a/b) = %q", got)
	}
	reqs := f.requests()
	for _, r := range reqs {
		if r.query.Get("delimiter") != "/" {
			t.Errorf("ListDir sent query %v without delimiter=/", r.query)
		}
	}
	// A plain List never sends one.
	f.mu.Lock()
	f.reqs = nil
	f.mu.Unlock()
	if got := listKeys(t, s, "a/", ""); !slices.Equal(got, []string{"a/b.csv", "a/b/y.csv", "a/bc/x.csv"}) {
		t.Errorf("List(a/) = %q", got)
	}
	if f.requests()[0].query.Has("delimiter") {
		t.Errorf("List sent a delimiter: %v", f.requests()[0].query)
	}
}

func TestListDirPagesOfOnlyCommonPrefixes(t *testing.T) {
	var keys []string
	for i := range 9 {
		keys = append(keys, fmt.Sprintf("d%d/x.csv", i))
	}
	keys = append(keys, "f1.csv", "f2.csv")
	f, srv := newFakeS3(t, "bkt", keys...)
	s := fakeStore(t, f, srv.URL, func(c *Config) { c.PageSize = 3 })

	if got := dirKeys(t, s, "", ""); !slices.Equal(got, []string{"f1.csv", "f2.csv"}) {
		t.Errorf("ListDir = %q", got)
	}
	reqs := f.requests()
	if len(reqs) != 4 { // d0-d2, d3-d5, d6-d8, f1-f2
		t.Fatalf("took %d requests, want 4 (three pages of common prefixes, then the files)", len(reqs))
	}
	for i, r := range reqs[1:] {
		if r.query.Get("continuation-token") == "" || r.query.Has("start-after") {
			t.Errorf("request %d: query %v, want the continuation token and no start-after", i+1, r.query)
		}
	}

	// StartAfter goes on the first request only, and a cursor inside a rolled-up
	// directory neither repeats nor skips what follows it.
	f.mu.Lock()
	f.reqs = nil
	f.mu.Unlock()
	if got := dirKeys(t, s, "", "d4/x.csv"); !slices.Equal(got, []string{"f1.csv", "f2.csv"}) {
		t.Errorf("ListDir after d4/x.csv = %q", got)
	}
	if reqs := f.requests(); reqs[0].query.Get("start-after") != "d4/x.csv" || (len(reqs) > 1 && reqs[1].query.Has("start-after")) {
		t.Errorf("start-after handling: %v", queriesOf(reqs))
	}

	// Stopping early does not fetch the later pages.
	f.mu.Lock()
	f.reqs = nil
	f.mu.Unlock()
	for _, err := range s.ListDir(t.Context(), "f", "") {
		if err != nil {
			t.Fatal(err)
		}
		break
	}
	if n := len(f.requests()); n != 1 {
		t.Errorf("breaking after the first object took %d requests, want 1", n)
	}
}

func TestListDirKeepsThePrefixScope(t *testing.T) {
	f, srv := newFakeS3(t, "bkt", "tenant1/a.csv", "tenant1/dir/b.csv", "tenant1/dir/sub/c.csv", "tenant10/x.csv", "top.csv")
	s := fakeStore(t, f, srv.URL, func(c *Config) { c.Prefix = "tenant1" })

	if got := dirKeys(t, s, "", ""); !slices.Equal(got, []string{"a.csv"}) {
		t.Errorf("ListDir = %q", got)
	}
	if got := dirKeys(t, s, "dir/", ""); !slices.Equal(got, []string{"dir/b.csv"}) {
		t.Errorf("ListDir(dir/) = %q", got)
	}
	if got := dirKeys(t, s, "", "a.csv"); len(got) != 0 {
		t.Errorf("ListDir after a.csv = %q", got)
	}
	reqs := f.requests()
	if p := reqs[0].query.Get("prefix"); p != "tenant1/" {
		t.Errorf("sent prefix %q, want tenant1/", p)
	}
	if p := reqs[1].query.Get("prefix"); p != "tenant1/dir/" {
		t.Errorf("sent prefix %q", p)
	}
	if a := reqs[2].query.Get("start-after"); a != "tenant1/a.csv" {
		t.Errorf("sent start-after %q", a)
	}
}

// A server that ignores Delimiter still gets a correct, if slower, ListDir.
func TestListDirCorrectsServerThatIgnoresDelimiter(t *testing.T) {
	f, srv := newFakeS3(t, "bkt", "a.csv", "d/b.csv", "d/e/c.csv")
	f.ignoreDelimiter = true
	s := fakeStore(t, f, srv.URL, nil)
	if got := dirKeys(t, s, "", ""); !slices.Equal(got, []string{"a.csv"}) {
		t.Errorf("ListDir = %q, want [a.csv]", got)
	}
	if got := dirKeys(t, s, "d/", ""); !slices.Equal(got, []string{"d/b.csv"}) {
		t.Errorf("ListDir(d/) = %q, want [d/b.csv]", got)
	}
}

func TestListDirErrorsAndCancel(t *testing.T) {
	f, srv := newFakeS3(t, "bkt", "k1", "k2")
	f.failStatus, f.failCode = 503, "SlowDown"
	s := fakeStore(t, f, srv.URL, nil)
	var errs, objs int
	for _, err := range s.ListDir(t.Context(), "", "") {
		if err != nil {
			errs++
		} else {
			objs++
		}
	}
	if errs != 1 || objs != 0 || len(f.requests()) != 1 {
		t.Errorf("failing ListDir: %d errors, %d objects, %d requests; want 1, 0, 1", errs, objs, len(f.requests()))
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	n := 0
	var err error
	for _, e := range s.ListDir(ctx, "", "") {
		n++
		err = e
	}
	if n != 1 || !errors.Is(err, context.Canceled) {
		t.Errorf("cancelled ListDir yielded %d elements, last error %v", n, err)
	}
}

func TestPutStreamsAnUnsignedPayloadUnderThePrefix(t *testing.T) {
	f, srv := newFakeS3(t, "bkt")
	s := fakeStore(t, f, srv.URL, func(c *Config) { c.Prefix = "tenant" })

	// io.LimitReader hides Seek, as an HTTP or archive stream would.
	body := io.LimitReader(strings.NewReader("a,b\n"), 4)
	if err := s.Put(t.Context(), "out/a.csv", body, 4); err != nil {
		t.Fatal(err)
	}
	reqs := f.requests()
	if len(reqs) != 1 || reqs[0].method != "PUT" || reqs[0].path != "/bkt/tenant/out/a.csv" {
		t.Fatalf("requests = %+v, want one PUT of the prefixed key", reqs)
	}
	h := reqs[0].header
	if got := h.Get("X-Amz-Content-Sha256"); got != "UNSIGNED-PAYLOAD" {
		t.Errorf("X-Amz-Content-Sha256 = %q, want UNSIGNED-PAYLOAD", got)
	}
	if !strings.HasPrefix(h.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
		t.Errorf("request is not signed: Authorization = %q", h.Get("Authorization"))
	}
	if h.Get("Content-Length") != "4" && h.Get("X-Amz-Decoded-Content-Length") != "" {
		t.Errorf("body went out chunked: %v", h)
	}
	for name := range h {
		if strings.HasPrefix(name, "X-Amz-Checksum") || name == "X-Amz-Trailer" {
			t.Errorf("unrequested checksum header %s (R2 rejects it)", name)
		}
	}
}

func TestWriteErrors(t *testing.T) {
	f, srv := newFakeS3(t, "bkt")
	s := fakeStore(t, f, srv.URL, nil)

	if err := s.Put(t.Context(), "big", strings.NewReader(""), maxPutSize+1); err == nil {
		t.Error("Put above the single-request ceiling succeeded")
	}
	if n := len(f.requests()); n != 0 {
		t.Errorf("an oversized Put made %d requests, want none", n)
	}

	f.failStatus, f.failCode = 404, "NoSuchKey"
	if err := s.Delete(t.Context(), "gone"); err != nil {
		t.Errorf("Delete answered NoSuchKey = %v, want nil", err)
	}
	f.failStatus, f.failCode = 404, "NoSuchBucket"
	if err := s.Delete(t.Context(), "k"); err == nil {
		t.Error("Delete in a missing bucket succeeded")
	}
	f.failStatus, f.failCode = 503, "SlowDown"
	f.mu.Lock()
	f.reqs = nil
	f.mu.Unlock()
	if err := s.Put(t.Context(), "k", strings.NewReader("x"), 1); err == nil {
		t.Error("Put against a failing server succeeded")
	}
	if err := s.Delete(t.Context(), "k"); err == nil {
		t.Error("Delete against a failing server succeeded")
	}
	if n := len(f.requests()); n != 2 {
		t.Errorf("a failing Put and Delete made %d requests, want 2 (no retries)", n)
	}
}
