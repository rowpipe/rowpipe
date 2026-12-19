package s3

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/rowpipe/rowpipe/remote"
	"github.com/rowpipe/rowpipe/remote/remotetest"
)

// The contract suite runs against the local Cloudflare R2 emulator (Miniflare). The
// credentials are that emulator's fixed test pair, not secrets. Without a reachable
// emulator the tests skip; setting REMOTE_TEST_S3_ENDPOINT makes an unreachable (or
// bucket-less) endpoint fatal instead, so CI that configures one cannot pass by
// silently skipping.
const (
	defaultEmulatorEndpoint = "http://127.0.0.1:3527/cdn-cgi/local/r2/s3"
	defaultEmulatorBucket   = "opsreply-test"
)

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

type emulator struct {
	cfg      Config
	explicit bool
}

var (
	emuOnce   sync.Once
	emuResult emulator
	emuErr    error
	runID     = newRunID()
	seedCount atomic.Int64
)

func newRunID() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return time.Now().UTC().Format("20060102T150405Z") + "-" + hex.EncodeToString(b)
}

// emulatorConfig returns the target config, or skips/fails the test when it is
// not reachable. Reachability is probed once per test binary.
func emulatorConfig(t *testing.T) Config {
	t.Helper()
	emuOnce.Do(func() {
		endpoint := os.Getenv("REMOTE_TEST_S3_ENDPOINT")
		explicit := endpoint != ""
		if !explicit {
			endpoint = defaultEmulatorEndpoint
		}
		emuResult = emulator{
			explicit: explicit,
			cfg: Config{
				Endpoint:        endpoint,
				Bucket:          envOr("REMOTE_TEST_S3_BUCKET", defaultEmulatorBucket),
				Region:          envOr("REMOTE_TEST_S3_REGION", "auto"),
				PathStyle:       true,
				AccessKeyID:     envOr("REMOTE_TEST_S3_ACCESS_KEY_ID", "test"),
				SecretAccessKey: envOr("REMOTE_TEST_S3_SECRET_ACCESS_KEY", "testsecret"),
			},
		}
		emuErr = probe(emuResult.cfg)
	})
	if emuErr != nil {
		if emuResult.explicit {
			t.Fatalf("S3 endpoint %s is configured but not usable: %v", emuResult.cfg.Endpoint, emuErr)
		}
		t.Skipf("no R2 emulator at %s (%v); set REMOTE_TEST_S3_ENDPOINT to require one", emuResult.cfg.Endpoint, emuErr)
	}
	return emuResult.cfg
}

func probe(cfg Config) error {
	u, err := url.Parse(cfg.Endpoint)
	if err != nil {
		return err
	}
	host := u.Host
	if u.Port() == "" {
		host = net.JoinHostPort(u.Hostname(), map[string]string{"http": "80", "https": "443"}[u.Scheme])
	}
	conn, err := net.DialTimeout("tcp", host, 2*time.Second)
	if err != nil {
		return err
	}
	_ = conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := newClient(ctx, cfg)
	if err != nil {
		return err
	}
	if _, err := client.HeadBucket(ctx, &awss3.HeadBucketInput{Bucket: aws.String(cfg.Bucket)}); err != nil {
		return fmt.Errorf("bucket %q: %w", cfg.Bucket, err)
	}
	return nil
}

// newEmulatorReader seeds the objects under a prefix unique to this run and call, so
// a shared bucket is untouched and parallel runs do not collide, and deletes them
// when the test ends.
func newEmulatorReader(t *testing.T, seeds []remotetest.Seed, opts remotetest.Options) remote.Reader {
	t.Helper()
	cfg := emulatorConfig(t)
	cfg.Prefix = fmt.Sprintf("remote-contract/%s/%d/", runID, seedCount.Add(1))
	cfg.PageSize = opts.PageSize

	ctx := t.Context()
	store, err := New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		if err := deletePrefix(cctx, store.client, cfg.Bucket, cfg.Prefix); err != nil {
			t.Errorf("cleanup of %s: %v", cfg.Prefix, err)
		}
	})
	for _, s := range seeds {
		_, err := store.client.PutObject(ctx, &awss3.PutObjectInput{
			Bucket:        aws.String(cfg.Bucket),
			Key:           aws.String(cfg.Prefix + s.Key),
			Body:          s.Content(),
			ContentLength: aws.Int64(s.Size),
		})
		if err != nil {
			t.Fatalf("seed %q: %v", s.Key, err)
		}
	}
	return store
}

func deletePrefix(ctx context.Context, client *awss3.Client, bucket, prefix string) error {
	in := &awss3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(prefix)}
	for {
		page, err := client.ListObjectsV2(ctx, in)
		if err != nil {
			return err
		}
		for _, o := range page.Contents {
			if _, err := client.DeleteObject(ctx, &awss3.DeleteObjectInput{Bucket: aws.String(bucket), Key: o.Key}); err != nil {
				return err
			}
		}
		if !aws.ToBool(page.IsTruncated) {
			return nil
		}
		in.ContinuationToken = page.NextContinuationToken
	}
}

func TestContract(t *testing.T) {
	emulatorConfig(t) // skip or fail once, before the subtests
	remotetest.Run(t, newEmulatorReader)
}
