// Package gcs is the Google Cloud Storage backend of the remote package. It speaks
// the JSON REST API directly, so its only dependency beyond the standard library is
// golang.org/x/oauth2/google for tokens; it does not use cloud.google.com/go/storage.
//
// List pages through objects.list; Open reads an object's metadata and then streams
// its media, pinned to that generation; Put is one simple upload (atomic, not
// resumable); Delete is objects.delete. Nothing is retried.
//
// The package never reads the environment itself. Credentials are Config fields;
// with none given, Application Default Credentials are used, and that lookup (not
// this package) is what may consult GOOGLE_APPLICATION_CREDENTIALS, the gcloud
// configuration or the metadata server.
package gcs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"

	"github.com/rowpipe/rowpipe/remote"
)

const (
	defaultEndpoint = "https://storage.googleapis.com"
	scope           = "https://www.googleapis.com/auth/devstorage.read_write"
	maxPageSize     = 1000 // the objects.list ceiling for maxResults
	maxErrorBody    = 4 << 10
)

// Config describes one bucket (or one prefix of it).
type Config struct {
	// Bucket is required.
	Bucket string
	// Prefix scopes the Store to a key prefix inside the bucket: every method takes
	// and returns keys relative to it, and nothing outside it is reachable. A
	// missing trailing "/" is added. Empty means the whole bucket.
	Prefix string
	// Endpoint overrides the service URL (an emulator, a private endpoint); a path
	// is kept. Empty means https://storage.googleapis.com. Whatever token is in use
	// is sent to it.
	Endpoint string

	// TokenSource, when non-nil, is used as is and wins over CredentialsJSON.
	TokenSource oauth2.TokenSource
	// CredentialsJSON is a service account key file's content. No other credential
	// type is accepted here; for one, build a TokenSource.
	CredentialsJSON []byte
	// Anonymous sends no credentials (public buckets, emulators). With none of the
	// three set, Application Default Credentials are used.
	Anonymous bool

	// PageSize is maxResults per list request: 1 to 1000, default 1000.
	PageSize int
	// Transport carries the requests; nil means http.DefaultTransport.
	Transport http.RoundTripper
}

// Store is a remote.Reader and remote.Writer over one bucket.
type Store struct {
	client   *http.Client
	endpoint string // no trailing "/"
	bucket   string
	prefix   string // "" or ends in "/"
	pageSize int
}

var (
	_ remote.Reader    = (*Store)(nil)
	_ remote.DirLister = (*Store)(nil)
	_ remote.Writer    = (*Store)(nil)
)

// Error is a response from the service that was not a success. Status tells a
// transient failure (429, 5xx) from a permanent one.
type Error struct {
	Status  int
	Message string
}

func (e *Error) Error() string {
	return fmt.Sprintf("HTTP %d: %s", e.Status, e.Message)
}

// New builds a Store. It makes no storage request; resolving Application Default
// Credentials may read files or ask the metadata server, and uses ctx.
func New(ctx context.Context, cfg Config) (*Store, error) {
	if cfg.Bucket == "" || strings.Contains(cfg.Bucket, "/") {
		return nil, errors.New("gcs: Bucket is required and must not contain '/'")
	}
	if cfg.Anonymous && (cfg.TokenSource != nil || cfg.CredentialsJSON != nil) {
		return nil, errors.New("gcs: Anonymous excludes TokenSource and CredentialsJSON")
	}
	if cfg.PageSize < 0 || cfg.PageSize > maxPageSize {
		return nil, fmt.Errorf("gcs: PageSize %d is outside 1..%d", cfg.PageSize, maxPageSize)
	}
	endpoint := defaultEndpoint
	if cfg.Endpoint != "" {
		u, err := url.Parse(cfg.Endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.RawQuery != "" || u.Fragment != "" {
			return nil, fmt.Errorf("gcs: Endpoint %q must be an http(s) URL with a host and no query", cfg.Endpoint)
		}
		endpoint = strings.TrimSuffix(cfg.Endpoint, "/")
	}
	prefix := cfg.Prefix
	if prefix != "" {
		if err := remote.ValidateKey(strings.TrimSuffix(prefix, "/")); err != nil {
			return nil, fmt.Errorf("gcs: Prefix: %w", err)
		}
		if !strings.HasSuffix(prefix, "/") {
			prefix += "/"
		}
	}
	transport := cfg.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	if !cfg.Anonymous {
		tokens, err := tokenSource(ctx, cfg)
		if err != nil {
			return nil, err
		}
		transport = &oauth2.Transport{Source: tokens, Base: transport}
	}
	client := &http.Client{
		Transport: transport,
		// The API does not redirect, and following one would carry the token along.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	pageSize := maxPageSize
	if cfg.PageSize > 0 {
		pageSize = cfg.PageSize
	}
	return &Store{client: client, endpoint: endpoint, bucket: cfg.Bucket, prefix: prefix, pageSize: pageSize}, nil
}

func tokenSource(ctx context.Context, cfg Config) (oauth2.TokenSource, error) {
	switch {
	case cfg.TokenSource != nil:
		return cfg.TokenSource, nil
	case cfg.CredentialsJSON != nil:
		// The source outlives this call, so its token requests must not be bound to ctx.
		creds, err := google.CredentialsFromJSONWithType(context.WithoutCancel(ctx), cfg.CredentialsJSON, google.ServiceAccount, scope)
		if err != nil {
			return nil, fmt.Errorf("gcs: CredentialsJSON: %w", err)
		}
		return creds.TokenSource, nil
	}
	tokens, err := google.DefaultTokenSource(context.WithoutCancel(ctx), scope)
	if err != nil {
		return nil, fmt.Errorf("gcs: application default credentials: %w", err)
	}
	return tokens, nil
}

type objectResource struct {
	Name       string    `json:"name"`
	Size       int64     `json:"size,string"`
	Updated    time.Time `json:"updated"`
	Generation string    `json:"generation"`
}

// object is the resource as this package reports it. The ETag is the generation,
// which changes with every write of the object's content.
func (o objectResource) object(key string) remote.Object {
	return remote.Object{Key: key, Size: o.Size, ModTime: o.Updated, ETag: o.Generation}
}

type listResponse struct {
	Items         []objectResource `json:"items"`
	NextPageToken string           `json:"nextPageToken"`
}

// List implements remote.Reader. It requests one page at a time and yields its
// objects before asking for the next. Keys that cannot be addressed uniformly
// (folder placeholders ending in "/", dot segments, control characters) are skipped.
func (s *Store) List(ctx context.Context, prefix, startAfter string) iter.Seq2[remote.Object, error] {
	return s.list(ctx, prefix, startAfter, "")
}

// ListDir implements remote.DirLister with delimiter "/": the service rolls
// everything below the next "/" into a prefix, which is ignored.
func (s *Store) ListDir(ctx context.Context, prefix, startAfter string) iter.Seq2[remote.Object, error] {
	return s.list(ctx, prefix, startAfter, "/")
}

// list is the shared paging loop; a non-empty delimiter lists one level.
func (s *Store) list(ctx context.Context, prefix, startAfter, delimiter string) iter.Seq2[remote.Object, error] {
	return func(yield func(remote.Object, error) bool) {
		query := url.Values{
			"prefix":     {s.prefix + prefix},
			"maxResults": {strconv.Itoa(s.pageSize)},
			"fields":     {"items(name,size,updated,generation),nextPageToken"},
		}
		if delimiter != "" {
			query.Set("delimiter", delimiter)
		}
		if startAfter != "" {
			query.Set("startOffset", s.prefix+startAfter) // inclusive: the key itself is dropped below
		}
		fail := func(err error) {
			if ctxErr := ctx.Err(); ctxErr != nil {
				err = fmt.Errorf("%w (%v)", ctxErr, err)
			}
			yield(remote.Object{}, fmt.Errorf("gcs: list gs://%s/%s: %w", s.bucket, s.prefix+prefix, err))
		}
		for {
			if err := ctx.Err(); err != nil {
				yield(remote.Object{}, err)
				return
			}
			var page listResponse
			if err := s.getJSON(ctx, s.objectsURL()+"?"+query.Encode(), &page); err != nil {
				fail(err)
				return
			}
			for _, item := range page.Items {
				key, isInScope := strings.CutPrefix(item.Name, s.prefix)
				if !isInScope {
					fail(fmt.Errorf("server returned object %q outside prefix %q", item.Name, s.prefix))
					return
				}
				rest, isUnderPrefix := strings.CutPrefix(key, prefix)
				if !isUnderPrefix || key <= startAfter || strings.HasSuffix(key, "/") ||
					(delimiter != "" && strings.Contains(rest, delimiter)) || remote.ValidateKey(key) != nil {
					continue
				}
				if err := ctx.Err(); err != nil {
					yield(remote.Object{}, err)
					return
				}
				if !yield(item.object(key), nil) {
					return
				}
			}
			if page.NextPageToken == "" {
				return
			}
			query.Set("pageToken", page.NextPageToken)
		}
	}
}

// Open implements remote.Reader with two requests: the metadata, then the media on
// condition that the object is still that generation, so the description always
// matches the bytes. An object replaced between the two is an *Error with status
// 412, not ErrNotFound. The bytes are those stored: an object uploaded with
// Content-Encoding gzip arrives compressed.
func (s *Store) Open(ctx context.Context, key string) (io.ReadCloser, remote.Object, error) {
	if err := ctx.Err(); err != nil {
		return nil, remote.Object{}, err
	}
	if err := remote.ValidateKey(key); err != nil {
		return nil, remote.Object{}, err
	}
	if strings.HasSuffix(key, "/") {
		return nil, remote.Object{}, fmt.Errorf("%w: %q", remote.ErrNotFound, key)
	}
	fail := func(err error) (io.ReadCloser, remote.Object, error) {
		if isStatus(err, http.StatusNotFound) {
			err = s.notFound(ctx, key, err)
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			err = fmt.Errorf("%w (%v)", ctxErr, err)
		}
		return nil, remote.Object{}, fmt.Errorf("gcs: open gs://%s/%s: %w", s.bucket, s.prefix+key, err)
	}

	var meta objectResource
	if err := s.getJSON(ctx, s.objectURL(key), &meta); err != nil {
		return fail(err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		s.objectURL(key)+"?alt=media&ifGenerationMatch="+url.QueryEscape(meta.Generation), nil)
	if err != nil {
		return fail(err)
	}
	// Asking for gzip stops the service (and Go's transport) from decompressing, so
	// the length is the Size reported.
	req.Header.Set("Accept-Encoding", "gzip")
	resp, err := s.do(req)
	if err != nil {
		return fail(err)
	}
	return resp.Body, meta.object(key), nil
}

// notFound turns a 404 about key into ErrNotFound, unless it is the bucket that is
// missing: the service answers 404 for both, so it asks the bucket.
func (s *Store) notFound(ctx context.Context, key string, cause error) error {
	var page listResponse
	if err := s.getJSON(ctx, s.objectsURL()+"?maxResults=1&fields=nextPageToken", &page); isStatus(err, http.StatusNotFound) {
		return fmt.Errorf("bucket %q: %w", s.bucket, err)
	}
	return fmt.Errorf("%w: %q: %w", remote.ErrNotFound, key, cause)
}

// Put implements remote.Writer with a single media upload, which the service
// applies atomically once it has all size bytes.
func (s *Store) Put(ctx context.Context, key string, body io.Reader, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := remote.ValidateObjectKey(key); err != nil {
		return err
	}
	fail := func(err error) error {
		return fmt.Errorf("gcs: put gs://%s/%s: %w", s.bucket, s.prefix+key, err)
	}
	if size < 0 {
		return fail(fmt.Errorf("negative size %d", size))
	}
	content := remote.NewPutBody(ctx, body, size)
	var payload io.Reader = content
	if size == 0 {
		if _, err := io.Copy(io.Discard, content); err != nil {
			return fail(err)
		}
		payload = http.NoBody
	}
	target := s.endpoint + "/upload/storage/v1/b/" + url.PathEscape(s.bucket) + "/o?" +
		url.Values{"uploadType": {"media"}, "name": {s.prefix + key}}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, payload)
	if err != nil {
		return fail(err)
	}
	req.ContentLength = size
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := s.do(req)
	if err != nil {
		if cause := content.Failure(); cause != nil {
			return fail(cause)
		}
		return fail(err)
	}
	drain(resp)
	return nil
}

// Delete implements remote.Writer.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := remote.ValidateObjectKey(key); err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, s.objectURL(key), nil)
	if err == nil {
		var resp *http.Response
		if resp, err = s.do(req); err == nil {
			drain(resp)
			return nil
		}
	}
	if isStatus(err, http.StatusNotFound) {
		if err = s.notFound(ctx, key, err); errors.Is(err, remote.ErrNotFound) {
			return nil
		}
	}
	return fmt.Errorf("gcs: delete gs://%s/%s: %w", s.bucket, s.prefix+key, err)
}

func (s *Store) objectsURL() string {
	return s.endpoint + "/storage/v1/b/" + url.PathEscape(s.bucket) + "/o"
}

// objectURL addresses one object. The name is a single path segment to the API, so
// everything reserved, "/" included, is percent-encoded.
func (s *Store) objectURL(key string) string {
	return s.objectsURL() + "/" + strings.ReplaceAll(url.QueryEscape(s.prefix+key), "+", "%20")
}

// do sends req and turns any status outside 2xx into an *Error.
func (s *Store) do(req *http.Request) (*http.Response, error) {
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode/100 == 2 {
		return resp, nil
	}
	defer drain(resp)
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
	message := strings.TrimSpace(string(raw))
	var doc struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(raw, &doc) == nil && doc.Error.Message != "" {
		message = doc.Error.Message
	}
	return nil, &Error{Status: resp.StatusCode, Message: message}
}

func (s *Store) getJSON(ctx context.Context, target string, into any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}
	resp, err := s.do(req)
	if err != nil {
		return err
	}
	defer drain(resp)
	if err := json.NewDecoder(resp.Body).Decode(into); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}

// drain lets the connection be reused.
func drain(resp *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBody))
	resp.Body.Close()
}

func isStatus(err error, status int) bool {
	var apiErr *Error
	return errors.As(err, &apiErr) && apiErr.Status == status
}
