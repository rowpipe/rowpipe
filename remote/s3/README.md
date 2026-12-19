# rowpipe/remote/s3

`github.com/rowpipe/rowpipe/remote/s3` is the S3-compatible backend of
[`remote`](../README.md): AWS S3, Cloudflare R2 (and its local emulator), MinIO and
anything else that speaks the S3 API: `List`, `ListDir`, `Open`, `Put`, `Delete`.

- **Dep:** `github.com/aws/aws-sdk-go-v2` (`config`, `credentials`, `service/s3`).
- **Module:** a sibling submodule of the rowpipe core, with its own `go.mod`.

```go
store, err := s3.New(ctx, s3.Config{
    Bucket:          "opsreply-test",
    Prefix:          "drop/acme",                      // optional: scope to a key prefix
    Endpoint:        "https://<acct>.r2.cloudflarestorage.com", // empty = AWS
    Region:          "auto",
    PathStyle:       true,                             // for any custom endpoint
    AccessKeyID:     id, SecretAccessKey: secret,      // constructor args, never read here
})
for obj, err := range store.List(ctx, "2026-12", lastKey) { ... } // key order, after lastKey
rc, obj, err := store.Open(ctx, "2026-12-19.csv")                 // ErrNotFound if absent
err = store.Put(ctx, "out/part-0.parquet", body, size)
```

## Config

| Field | Meaning |
|---|---|
| `Bucket` | required |
| `Prefix` | scopes the store to a key prefix; keys in and out are relative to it; a trailing `/` is added |
| `Endpoint` | service URL with scheme; its path is kept (`http://127.0.0.1:3527/cdn-cgi/local/r2/s3`); empty = AWS |
| `Region` | signing region; default `us-east-1` (R2 users may set `auto`) |
| `PathStyle` | `host/bucket/key` addressing; set it for MinIO, R2 and the emulator |
| `Credentials` | an `aws.CredentialsProvider`, used as is; wins over the static pair |
| `AccessKeyID`, `SecretAccessKey`, `SessionToken` | static credential (both or neither) |
| `PageSize` | `MaxKeys` per ListObjectsV2 request, 1 to 1000 (default 1000) |

With no `Credentials` and no static pair, the SDK's **default credential chain**
is used. The module itself never calls `os.Getenv`; the chain (not this package)
is what may read `AWS_*` variables, shared config files or instance metadata.

## Behavior

- **R2-compatible requests.** Checksums are computed and validated only when an
  operation requires one (`RequestChecksumCalculation` and
  `ResponseChecksumValidation` = `WhenRequired`), because R2 and its emulator
  reject the SDK's default CRC32 trailers and checksum-mode header.
- **No hidden retries.** The SDK retryer is disabled; a failed `List` page or
  `Open` returns the first error. `NoSuchKey`/`NotFound`/bare 404 on `Open` is
  `remote.ErrNotFound`; `NoSuchBucket` and everything else are the SDK's errors.
- **`List` streams.** One ListObjectsV2 page per request (`StartAfter` on the first,
  the continuation token after), objects yielded as each page arrives, no further
  request once the consumer stops. Keys are requested URL-encoded and decoded when
  the server confirms it. A server that ignores `StartAfter` is corrected
  client-side. Folder placeholder keys (`dir/`) and keys that fail
  `remote.ValidateKey` are not listed.
- **`ListDir`** (`remote.DirLister`) is ListObjectsV2 with `Delimiter: "/"`: the
  server rolls sub-trees up into common prefixes, which are skipped, so only the
  direct children of the prefix travel. Paging, `StartAfter`, the continuation
  token, `Config.Prefix` scoping and key filtering are those of `List`. `MaxKeys`
  counts common prefixes too, so a page can hold only common prefixes: it yields
  nothing and the next page is requested. A server that ignores the delimiter is
  corrected client-side (keys with a `/` after the prefix are dropped).
- **`Put`** is one streaming `PutObject`, at most 5 GiB, with no multipart upload.
  The payload is not signed (the headers are), because signing it would mean
  reading the body twice. **`Delete`** is `DeleteObject`.
- **ETag** is the S3 ETag without quotes (an MD5 for plain uploads, not for
  multipart or KMS-encrypted objects). `ModTime` has millisecond precision in
  listings and one second from `Open`; compare it only to itself.
- On a large unsorted prefix a modtime-cursor consumer pays O(n) per tick (S3 only
  lists by key); cap the window or name files so key order is time order.

## Local development

The repo-root `go.work` workspace (and its `replace` for `remote`) resolves
`remote` locally. **Before publishing:** pin a tagged `remote` version in `require`
(replacing the `v0.0.0` placeholder).

## Test

```sh
cd remote/s3 && go test ./...
```

The unit tests run against an in-process fake S3 server. The contract suite
(`TestContract`) runs against the local R2 emulator at
`http://127.0.0.1:3527/cdn-cgi/local/r2/s3`, bucket `opsreply-test` (the
emulator's fixed `test`/`testsecret` pair), and **skips** when it is unreachable.
Setting `REMOTE_TEST_S3_ENDPOINT` points the suite elsewhere and makes an
unreachable endpoint a **failure**; `REMOTE_TEST_S3_BUCKET`,
`REMOTE_TEST_S3_REGION`, `REMOTE_TEST_S3_ACCESS_KEY_ID` and
`REMOTE_TEST_S3_SECRET_ACCESS_KEY` override the rest. Each seeded store uses a key
prefix unique to the run (`remote-contract/<run id>/<n>/`) and deletes what it
created.
