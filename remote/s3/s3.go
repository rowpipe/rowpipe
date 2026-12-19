// Package s3 is the S3-compatible backend of the remote package: AWS S3, Cloudflare
// R2 (and its local emulator), MinIO and other servers that speak the S3 API.
//
// It is a thin adapter over aws-sdk-go-v2. List pages through ListObjectsV2 with
// StartAfter and yields keys as pages arrive; Open streams GetObject; Put streams
// one PutObject (so at most 5 GiB, with no multipart upload) and Delete is
// DeleteObject. Nothing is retried inside the module (the SDK's retryer is disabled):
// a failed call returns its error and the consumer, which already classifies
// transient from permanent failures, decides.
//
// The module never reads the environment itself. Credentials are Config fields; with
// none given the SDK's default credential chain is used, and that chain (not this
// package) is what may consult AWS_* variables, shared config files or instance
// metadata.
package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"github.com/rowpipe/rowpipe/remote"
)

const (
	maxPageSize     = 1000    // the S3 ceiling for MaxKeys
	maxPutSize      = 5 << 30 // the S3 ceiling for a single PutObject
	defaultRegion   = "us-east-1"
	defaultPageSize = maxPageSize
)

// Config describes one bucket (or one prefix of it).
type Config struct {
	// Bucket is required.
	Bucket string
	// Prefix scopes the Store to a key prefix inside the bucket: every method takes
	// and returns keys relative to it, and nothing outside it is reachable. A missing
	// trailing "/" is added. Empty means the whole bucket.
	Prefix string
	// Endpoint overrides the service URL, scheme included (for example
	// "https://<account>.r2.cloudflarestorage.com" or
	// "http://127.0.0.1:3527/cdn-cgi/local/r2/s3", whose path is kept). Empty uses
	// the AWS endpoint for Region.
	Endpoint string
	// Region signs requests. Empty means "us-east-1" (R2 and most S3-compatible
	// servers accept it; R2 users may prefer "auto"), unless the default credential
	// chain supplies a region.
	Region string
	// PathStyle addresses the bucket as host/bucket/key instead of
	// bucket.host/key. Set it for any custom Endpoint (MinIO, R2, the emulator),
	// whose bucket names do not resolve as DNS sub-domains.
	PathStyle bool

	// Credentials, when non-nil, is used as is and wins over the static pair.
	Credentials aws.CredentialsProvider
	// AccessKeyID and SecretAccessKey (with an optional SessionToken) are a static
	// credential. Give both or neither. With no Credentials and no static pair the
	// SDK's default chain is used.
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string

	// PageSize is the ListObjectsV2 MaxKeys per request: 1 to 1000, default 1000.
	// Smaller pages bound how much a listing holds at once and let tests span pages
	// with few objects.
	PageSize int
}

// Store is a remote.Reader and remote.Writer over one bucket.
type Store struct {
	client   *awss3.Client
	bucket   string
	prefix   string // "" or ends in "/"
	pageSize int32
}

var (
	_ remote.Reader = (*Store)(nil)
	_ remote.Writer = (*Store)(nil)
)

// New builds a Store. It makes no network call, except that resolving the default
// credential chain may load shared config files. The first request reveals bad
// credentials or a missing bucket.
func New(ctx context.Context, cfg Config) (*Store, error) {
	if cfg.Bucket == "" || strings.Contains(cfg.Bucket, "/") {
		return nil, errors.New("s3: Bucket is required and must not contain '/'")
	}
	if (cfg.AccessKeyID == "") != (cfg.SecretAccessKey == "") {
		return nil, errors.New("s3: AccessKeyID and SecretAccessKey must be set together")
	}
	if cfg.PageSize < 0 || cfg.PageSize > maxPageSize {
		return nil, fmt.Errorf("s3: PageSize %d is outside 1..%d", cfg.PageSize, maxPageSize)
	}
	if cfg.Endpoint != "" {
		u, err := url.Parse(cfg.Endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("s3: Endpoint %q must be an http(s) URL with a host", cfg.Endpoint)
		}
	}
	prefix := cfg.Prefix
	if prefix != "" {
		if err := remote.ValidateKey(strings.TrimSuffix(prefix, "/")); err != nil {
			return nil, fmt.Errorf("s3: Prefix: %w", err)
		}
		if !strings.HasSuffix(prefix, "/") {
			prefix += "/"
		}
	}
	client, err := newClient(ctx, cfg)
	if err != nil {
		return nil, err
	}
	pageSize := int32(defaultPageSize)
	if cfg.PageSize > 0 {
		pageSize = int32(cfg.PageSize)
	}
	return &Store{client: client, bucket: cfg.Bucket, prefix: prefix, pageSize: pageSize}, nil
}

// newClient builds the SDK client. The settings lifted from the two existing
// consumers:
//
//   - checksums only where an operation requires one: R2, its emulator and several
//     other servers reject the SDK's default CRC32 trailers on requests and refuse
//     (or mis-handle) the checksum-mode header on reads;
//   - no retries, so Open and List surface the first failure;
//   - path-style addressing and an endpoint override on request.
func newClient(ctx context.Context, cfg Config) (*awss3.Client, error) {
	tune := func(o *awss3.Options) {
		o.UsePathStyle = cfg.PathStyle
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
		o.Retryer = aws.NopRetryer{}
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
		}
	}
	region := cfg.Region
	switch {
	case cfg.Credentials != nil:
		return awss3.New(awss3.Options{Region: orDefault(region), Credentials: cfg.Credentials}, tune), nil
	case cfg.AccessKeyID != "":
		creds := credentials.NewStaticCredentialsProvider(cfg.AccessKeyID, cfg.SecretAccessKey, cfg.SessionToken)
		return awss3.New(awss3.Options{Region: orDefault(region), Credentials: creds}, tune), nil
	}
	var loadOpts []func(*config.LoadOptions) error
	if region != "" {
		loadOpts = append(loadOpts, config.WithRegion(region))
	}
	awsCfg, err := config.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return nil, fmt.Errorf("s3: default credential chain: %w", err)
	}
	awsCfg.Region = orDefault(awsCfg.Region)
	return awss3.NewFromConfig(awsCfg, tune), nil
}

func orDefault(region string) string {
	if region == "" {
		return defaultRegion
	}
	return region
}

// List implements remote.Reader. It requests one page at a time and yields its
// objects before asking for the next, so a consumer that stops early costs no more
// requests. Keys that cannot be addressed uniformly (folder placeholders ending in
// "/", dot segments, control characters) are skipped, and a server that ignores
// StartAfter is corrected client-side.
func (s *Store) List(ctx context.Context, prefix, startAfter string) iter.Seq2[remote.Object, error] {
	return s.list(ctx, prefix, startAfter, "")
}

// ListDir implements remote.DirLister with ListObjectsV2 Delimiter "/": the server
// rolls everything below the next "/" up into a common prefix, which is skipped, so
// only the direct children travel. Paging, StartAfter, the continuation token, the
// Config.Prefix scope and the key filtering are those of List. MaxKeys counts common
// prefixes too, so a page can hold only common prefixes; those pages yield nothing
// and the next is requested.
func (s *Store) ListDir(ctx context.Context, prefix, startAfter string) iter.Seq2[remote.Object, error] {
	return s.list(ctx, prefix, startAfter, "/")
}

var _ remote.DirLister = (*Store)(nil)

// list is the shared paging loop; a non-empty delimiter lists one level.
func (s *Store) list(ctx context.Context, prefix, startAfter, delimiter string) iter.Seq2[remote.Object, error] {
	return func(yield func(remote.Object, error) bool) {
		in := &awss3.ListObjectsV2Input{
			Bucket:       aws.String(s.bucket),
			Prefix:       aws.String(s.prefix + prefix),
			MaxKeys:      aws.Int32(s.pageSize),
			EncodingType: types.EncodingTypeUrl,
		}
		if delimiter != "" {
			in.Delimiter = aws.String(delimiter)
		}
		if startAfter != "" {
			in.StartAfter = aws.String(s.prefix + startAfter)
		}
		for {
			if err := ctx.Err(); err != nil {
				yield(remote.Object{}, err)
				return
			}
			page, err := s.client.ListObjectsV2(ctx, in)
			if err != nil {
				if ctxErr := ctx.Err(); ctxErr != nil {
					err = fmt.Errorf("%w (%v)", ctxErr, err)
				}
				yield(remote.Object{}, fmt.Errorf("s3: list s3://%s/%s: %w", s.bucket, s.prefix+prefix, err))
				return
			}
			urlEncoded := page.EncodingType == types.EncodingTypeUrl
			for _, o := range page.Contents {
				key, err := s.relativeKey(aws.ToString(o.Key), urlEncoded)
				if err != nil {
					yield(remote.Object{}, fmt.Errorf("s3: list s3://%s: %w", s.bucket, err))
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
				if !yield(objectFor(key, o), nil) {
					return
				}
			}
			if !aws.ToBool(page.IsTruncated) || aws.ToString(page.NextContinuationToken) == "" {
				return
			}
			in.ContinuationToken = page.NextContinuationToken
			in.StartAfter = nil // only valid on the first request; the token carries the position
		}
	}
}

// relativeKey decodes a listed key (when the server honoured encoding-type=url) and
// strips the Store's prefix.
func (s *Store) relativeKey(raw string, urlEncoded bool) (string, error) {
	key := raw
	if urlEncoded {
		decoded, err := url.QueryUnescape(raw)
		if err != nil {
			return "", fmt.Errorf("undecodable key %q: %w", raw, err)
		}
		key = decoded
	}
	rest, ok := strings.CutPrefix(key, s.prefix)
	if !ok {
		return "", fmt.Errorf("server returned key %q outside prefix %q", key, s.prefix)
	}
	return rest, nil
}

func objectFor(key string, o types.Object) remote.Object {
	return remote.Object{
		Key:     key,
		Size:    aws.ToInt64(o.Size),
		ModTime: aws.ToTime(o.LastModified),
		ETag:    cleanETag(aws.ToString(o.ETag)),
	}
}

// cleanETag drops the quotes S3 puts around an ETag, so the same value compares
// equal whether it came from a listing or from a read.
func cleanETag(etag string) string {
	return strings.Trim(etag, `"`)
}

// Open implements remote.Reader. The body is the live HTTP response stream; reading
// it is bounded only by the consumer. A key that names no object (a "directory", a
// missing key) is remote.ErrNotFound; NoSuchBucket and every other failure are
// returned as the SDK reported them.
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
	out, err := s.client.GetObject(ctx, &awss3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(s.prefix + key),
	})
	if err != nil {
		if isNotFound(err) {
			return nil, remote.Object{}, fmt.Errorf("%w: s3://%s/%s: %w", remote.ErrNotFound, s.bucket, s.prefix+key, err)
		}
		return nil, remote.Object{}, fmt.Errorf("s3: open s3://%s/%s: %w", s.bucket, s.prefix+key, err)
	}
	return out.Body, remote.Object{
		Key:     key,
		Size:    aws.ToInt64(out.ContentLength),
		ModTime: aws.ToTime(out.LastModified),
		ETag:    cleanETag(aws.ToString(out.ETag)),
	}, nil
}

// Put implements remote.Writer with a single PutObject, which S3 applies
// atomically. The body is streamed: its payload is not signed (the request headers
// are), because signing it would mean reading it twice. size is at most 5 GiB.
func (s *Store) Put(ctx context.Context, key string, body io.Reader, size int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := remote.ValidateObjectKey(key); err != nil {
		return err
	}
	if size < 0 || size > maxPutSize {
		return fmt.Errorf("s3: put s3://%s/%s: size %d is outside 0..%d", s.bucket, s.prefix+key, size, int64(maxPutSize))
	}
	content := remote.NewPutBody(ctx, body, size)
	var payload io.Reader = content
	if size == 0 {
		// Nothing will be read from an empty body, so check the source is empty first.
		if _, err := io.Copy(io.Discard, content); err != nil {
			return fmt.Errorf("s3: put s3://%s/%s: %w", s.bucket, s.prefix+key, err)
		}
		payload = bytes.NewReader(nil)
	}
	_, err := s.client.PutObject(ctx, &awss3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(s.prefix + key),
		Body:          payload,
		ContentLength: aws.Int64(size),
	}, awss3.WithAPIOptions(v4.SwapComputePayloadSHA256ForUnsignedPayloadMiddleware))
	if err != nil {
		// A refused body aborts the request; report why it was refused rather than
		// the transport error that followed.
		if cause := content.Failure(); cause != nil {
			err = cause
		} else if ctxErr := ctx.Err(); ctxErr != nil {
			err = fmt.Errorf("%w (%v)", ctxErr, err)
		}
		return fmt.Errorf("s3: put s3://%s/%s: %w", s.bucket, s.prefix+key, err)
	}
	return nil
}

// Delete implements remote.Writer. S3 reports success for a missing key; a server
// that answers "no such key" instead is treated the same.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := remote.ValidateObjectKey(key); err != nil {
		return err
	}
	_, err := s.client.DeleteObject(ctx, &awss3.DeleteObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(s.prefix + key),
	})
	if err != nil && !isNotFound(err) {
		if ctxErr := ctx.Err(); ctxErr != nil {
			err = fmt.Errorf("%w (%v)", ctxErr, err)
		}
		return fmt.Errorf("s3: delete s3://%s/%s: %w", s.bucket, s.prefix+key, err)
	}
	return nil
}

// isNotFound reports whether err says the object (not the bucket) does not exist:
// the NoSuchKey / NotFound codes, or a bare 404 without an error document (some
// proxies and emulators).
func isNotFound(err error) bool {
	var noSuchKey *types.NoSuchKey
	var notFound *types.NotFound
	if errors.As(err, &noSuchKey) || errors.As(err, &notFound) {
		return true
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch strings.ToLower(apiErr.ErrorCode()) {
		case "nosuchkey", "notfound":
			return true
		case "nosuchbucket":
			return false
		}
	}
	var respErr *awshttp.ResponseError
	return errors.As(err, &respErr) && respErr.HTTPStatusCode() == http.StatusNotFound
}
