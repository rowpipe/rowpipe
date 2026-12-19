# rowpipe/remote/gcs

`github.com/rowpipe/rowpipe/remote/gcs` is the Google Cloud Storage backend of
[`remote`](../README.md): `List`, `ListDir`, `Open`, `Put`, `Delete`.

- **Dep:** `golang.org/x/oauth2` (`google`). It speaks the JSON REST API itself and
  does not use `cloud.google.com/go/storage`, to keep the dependency small.
- **Module:** a sibling submodule of the rowpipe core, with its own `go.mod`.

```go
store, err := gcs.New(ctx, gcs.Config{Bucket: "acme-exports", Prefix: "drop"})
for obj, err := range store.List(ctx, "2026-12", lastKey) { ... }
rc, obj, err := store.Open(ctx, "2026-12-19.csv") // ErrNotFound if absent
err = store.Put(ctx, "out/part-0.parquet", body, size)
```

## Config

| Field | Meaning |
|---|---|
| `Bucket` | required |
| `Prefix` | scopes the store to a key prefix; keys in and out are relative to it; a trailing `/` is added |
| `Endpoint` | service URL (emulator, private endpoint), path kept; empty = `https://storage.googleapis.com`. The token is sent to it |
| `TokenSource` | an `oauth2.TokenSource`, used as is; wins over `CredentialsJSON` |
| `CredentialsJSON` | a **service account** key file's content; other credential types are refused |
| `Anonymous` | no credentials (public buckets, emulators) |
| `PageSize` | `maxResults` per list request, 1 to 1000 (default 1000) |
| `Transport` | `http.RoundTripper`, default `http.DefaultTransport` |

With none of `TokenSource`, `CredentialsJSON` and `Anonymous`, **Application
Default Credentials** are used, with the `devstorage.read_write` scope. The module
never calls `os.Getenv`; the ADC lookup may.

## Behavior

- **ETag is the object generation**, which changes on every content write.
- **`Open` is two requests:** metadata, then media conditional on that generation,
  so the description always matches the bytes. An object replaced between the two
  is an `*Error` with status 412, not `ErrNotFound`.
- **Stored bytes are returned.** An object uploaded with `Content-Encoding: gzip`
  arrives compressed, so its length is `Object.Size`.
- **`Put` is one simple upload:** atomic, streamed, not resumable.
- **No retries, no redirects.** A non-2xx response is an `*Error{Status, Message}`;
  `Status` tells a transient failure (429, 5xx) from a permanent one.
- A missing bucket is not `ErrNotFound`: on a 404 the store asks the bucket, which
  costs one more request on that path.

## Test

```sh
cd remote/gcs && go test ./...
```

The contract suite and unit tests run against an in-process fake of the JSON API
(`fake_test.go`). Nothing here has been run against the real service.
