package gcs

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"golang.org/x/oauth2"

	"github.com/rowpipe/rowpipe/remote"
	"github.com/rowpipe/rowpipe/remote/remotetest"
)

func newStore(t *testing.T, cfg Config) *Store {
	t.Helper()
	s, err := New(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func fakeStore(t *testing.T, mutate func(*Config), names ...string) (*fakeGCS, *Store) {
	t.Helper()
	f, srv := newFakeGCS(t, "bkt")
	for _, name := range names {
		body := "body of " + name
		if _, err := f.store(name, strings.NewReader(body), int64(len(body))); err != nil {
			t.Fatal(err)
		}
	}
	cfg := Config{Bucket: "bkt", Endpoint: srv.URL, Anonymous: true}
	if mutate != nil {
		mutate(&cfg)
	}
	return f, newStore(t, cfg)
}

func TestContract(t *testing.T) {
	remotetest.Run(t, func(t *testing.T, seeds []remotetest.Seed, opts remotetest.Options) remote.Reader {
		t.Helper()
		f, s := fakeStore(t, func(c *Config) { c.Prefix, c.PageSize = "area/one", opts.PageSize })
		for _, seed := range seeds {
			if _, err := f.store("area/one/"+seed.Key, seed.Content(), seed.Size); err != nil {
				t.Fatalf("seed %q: %v", seed.Key, err)
			}
		}
		// Outside the prefix: must never show through.
		for _, name := range []string{"area/on", "area/one.csv", "area/two/x.csv", "z"} {
			if _, err := f.store(name, strings.NewReader("outside"), 7); err != nil {
				t.Fatal(err)
			}
		}
		return s
	})
}

func keys(t *testing.T, s *Store, prefix, after string) []string {
	t.Helper()
	var out []string
	for o, err := range s.List(t.Context(), prefix, after) {
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		out = append(out, o.Key)
	}
	return out
}

func TestListPagesLazily(t *testing.T) {
	f, s := fakeStore(t, func(c *Config) { c.PageSize = 2 }, "k1", "k2", "k3", "k4", "k5")
	for range s.List(t.Context(), "", "k1") {
		break
	}
	reqs := f.requests()
	if len(reqs) != 1 {
		t.Fatalf("a consumer that stopped on the first object cost %d requests, want 1", len(reqs))
	}
	q := reqs[0].query
	if q.Get("startOffset") != "k1" || q.Get("maxResults") != "2" || q.Has("delimiter") {
		t.Errorf("query = %v", q)
	}
}

func TestListSkipsKeysThatCannotBeAddressed(t *testing.T) {
	_, s := fakeStore(t, nil, "ok", "dir/", "a/../b", "c/./d", "tab\there")
	if got := keys(t, s, "", ""); !slices.Equal(got, []string{"ok"}) {
		t.Errorf("List = %q, want only ok", got)
	}
}

func TestObjectNamesAreOnePathSegment(t *testing.T) {
	name := "a b/c+d/#?%&.csv"
	f, s := fakeStore(t, nil, name)
	rc, _, err := s.Open(t.Context(), name)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	if body, _ := io.ReadAll(rc); string(body) != "body of "+name {
		t.Errorf("body = %q", body)
	}
	reqs := f.requests()
	if want := "/storage/v1/b/bkt/o/a%20b%2Fc%2Bd%2F%23%3F%25%26.csv"; reqs[0].path != want {
		t.Errorf("path = %s, want %s", reqs[0].path, want)
	}
	media := reqs[len(reqs)-1]
	if media.query.Get("alt") != "media" || media.query.Get("ifGenerationMatch") == "" || media.header.Get("Accept-Encoding") != "gzip" {
		t.Errorf("media request: query %v, Accept-Encoding %q", media.query, media.header.Get("Accept-Encoding"))
	}
}

func TestOpenOfAReplacedObjectIsNotErrNotFound(t *testing.T) {
	f, s := fakeStore(t, nil, "k")
	f.onMedia = func(f *fakeGCS, name string) {
		if _, err := f.store(name, strings.NewReader("newer"), 5); err != nil {
			t.Error(err)
		}
	}
	_, _, err := s.Open(t.Context(), "k")
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusPreconditionFailed || errors.Is(err, remote.ErrNotFound) {
		t.Errorf("Open of an object replaced mid-call: %v, want a 412 *Error", err)
	}
}

func TestMissingBucketIsNotErrNotFound(t *testing.T) {
	_, srv := newFakeGCS(t, "bkt")
	s := newStore(t, Config{Bucket: "other", Endpoint: srv.URL, Anonymous: true})
	if _, _, err := s.Open(t.Context(), "k"); err == nil || errors.Is(err, remote.ErrNotFound) {
		t.Errorf("Open in a missing bucket: %v", err)
	}
	if err := s.Delete(t.Context(), "k"); err == nil {
		t.Error("Delete in a missing bucket succeeded")
	}
}

func TestFailuresAreNotRetried(t *testing.T) {
	f, s := fakeStore(t, nil, "k")
	f.failStatus = http.StatusServiceUnavailable
	ops := map[string]func() error{
		"open":   func() error { _, _, err := s.Open(t.Context(), "k"); return err },
		"put":    func() error { return s.Put(t.Context(), "k", strings.NewReader("x"), 1) },
		"delete": func() error { return s.Delete(t.Context(), "k") },
		"list": func() (failure error) {
			for _, err := range s.List(t.Context(), "", "") {
				failure = err
			}
			return failure
		},
	}
	for name, op := range ops {
		before := len(f.requests())
		var apiErr *Error
		if err := op(); !errors.As(err, &apiErr) || apiErr.Status != 503 || apiErr.Message != "fake failure" {
			t.Errorf("%s: error %v, want a 503 *Error", name, err)
		}
		if n := len(f.requests()) - before; n != 1 {
			t.Errorf("%s made %d requests, want 1", name, n)
		}
	}
}

func TestTokenIsSentAndRedirectsAreNotFollowed(t *testing.T) {
	var auth []string
	elsewhere := 0
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere++ }))
	defer target.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = append(auth, r.Header.Get("Authorization"))
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer srv.Close()

	s := newStore(t, Config{Bucket: "bkt", Endpoint: srv.URL,
		TokenSource: oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "tok"})})
	_, _, err := s.Open(t.Context(), "k")
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusFound {
		t.Errorf("Open answered by a redirect: %v, want a 302 *Error", err)
	}
	if !slices.Equal(auth, []string{"Bearer tok"}) || elsewhere != 0 {
		t.Errorf("Authorization = %q, redirect followed %d times", auth, elsewhere)
	}
}

func serviceAccountJSON(t *testing.T, tokenURL string) []byte {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	doc, err := json.Marshal(map[string]string{
		"type":         "service_account",
		"client_email": "svc@example.iam.gserviceaccount.com",
		"private_key":  string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})),
		"token_uri":    tokenURL,
	})
	if err != nil {
		t.Fatal(err)
	}
	return doc
}

func TestCredentialsJSON(t *testing.T) {
	tokens := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"minted","token_type":"Bearer","expires_in":3600}`)
	}))
	defer tokens.Close()
	f, srv := newFakeGCS(t, "bkt")

	ctx, cancel := context.WithCancel(t.Context())
	s, err := New(ctx, Config{Bucket: "bkt", Endpoint: srv.URL, CredentialsJSON: serviceAccountJSON(t, tokens.URL)})
	if err != nil {
		t.Fatal(err)
	}
	cancel() // the token source must not depend on the context New was given
	if got := keys(t, s, "", ""); len(got) != 0 {
		t.Errorf("List = %q", got)
	}
	if got := f.requests()[0].header.Get("Authorization"); got != "Bearer minted" {
		t.Errorf("Authorization = %q", got)
	}

	// Other credential types are refused: an external_account file can name
	// arbitrary URLs and executables.
	if _, err := New(t.Context(), Config{Bucket: "bkt", CredentialsJSON: []byte(`{"type":"external_account"}`)}); err == nil {
		t.Error("New accepted an external_account credential")
	}
}

func TestNewValidatesConfig(t *testing.T) {
	token := oauth2.StaticTokenSource(&oauth2.Token{})
	for name, cfg := range map[string]Config{
		"no bucket":        {},
		"bucket with path": {Bucket: "a/b", Anonymous: true},
		"both auth":        {Bucket: "b", Anonymous: true, TokenSource: token},
		"page size":        {Bucket: "b", Anonymous: true, PageSize: 1001},
		"endpoint":         {Bucket: "b", Anonymous: true, Endpoint: "localhost:4443"},
		"endpoint query":   {Bucket: "b", Anonymous: true, Endpoint: "http://localhost/?a=1"},
		"prefix":           {Bucket: "b", Anonymous: true, Prefix: "../x"},
		"bad json":         {Bucket: "b", CredentialsJSON: []byte("{")},
	} {
		if _, err := New(t.Context(), cfg); err == nil {
			t.Errorf("%s: New succeeded", name)
		}
	}
}
