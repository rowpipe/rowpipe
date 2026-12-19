# rowpipe/remote

`github.com/rowpipe/rowpipe/remote` lists and opens objects held on remote
storage (and the local filesystem) behind one small interface. It does **not**
produce a `rowpipe.Source`: the seam between storage and the pipeline is bytes.
A consumer lists objects, opens one as an `io.ReadCloser`, and passes that stream
to `rowpipe.NewReader`, `xlsx.OpenReader` or the Parquet reader. xlsx buffers its
whole file, so a consumer that opens remote xlsx needs its own size cap.

- **Dep:** none (stdlib only; it does not even import the rowpipe core).
- **Module:** a sibling submodule of the rowpipe core, with its own `go.mod`.
- **Backends:** this module ships the local filesystem (`Local`). Each network
  backend is its own module, so a consumer pays only for the SDKs it imports:
  [`remote/s3`](s3/README.md) (S3, R2, MinIO), [`remote/gcs`](gcs/README.md),
  [`remote/sftp`](sftp/README.md). All four implement `Reader`, `DirLister` and
  `Writer`.

It is not a general object-store client or a sync engine: no multipart tuning, ACLs,
bucket management or change notification. It lives in the rowpipe repo because that
is the module its consumers already share.

Two rules hold for every backend: **credentials are constructor arguments**, never
read from the environment by these packages (an SDK's default credential chain may,
when none are given), and **nothing is retried**, so the consumer classifies
transient from permanent failures.

```go
type Reader interface {
    List(ctx context.Context, prefix, startAfter string) iter.Seq2[Object, error]
    Open(ctx context.Context, key string) (io.ReadCloser, Object, error)
}
```

## Contract

- **`List` is key-ordered** (byte order of the UTF-8 key), strictly after
  `startAfter`, under a **literal string prefix** (`"in/2026"` matches
  `in/2026-12-19.csv`). It streams page by page and stops when the consumer
  stops ranging. An error is yielded once as `(Object{}, err)` and ends the
  iterator; a cancelled context yields an error wrapping `ctx.Err()` next.
- **Not modtime order.** S3 and GCS can only list lexicographically. A consumer
  that wants a `(modtime, key)` cursor collects a bounded window from
  `startAfter`, filters, sorts and caps; one that names files so key order is
  time order (`2026-12-19.csv`) gets an O(new files) scan.
- **Every listed key is addressable**: valid UTF-8, no control characters, no `.`
  or `..` segment (`ValidateKey`), and not a folder placeholder ending in `/`.
  Objects that are not are not listed.
- **`Open`** returns `ErrNotFound` (check with `errors.Is`) for a missing key,
  including a key that names only a directory or prefix. A key that fails
  `ValidateKey` is rejected, not reported missing. Nothing is retried; every other
  error is the backend's own.
- **`Object.ETag`** is the store's ETag (unquoted) or, where it has none (local
  filesystem, SFTP), `"{size}-{mtimeNano}"`. Fold it into dedup keys and
  skip-unchanged checks; it is not a content hash. Do not compare `ModTime`
  across backends (precision differs).
- **`DirLister`** (optional) adds `ListDir(ctx, prefix, startAfter)`: one directory
  level, like S3's `Delimiter="/"`. It yields the objects `List` would yield whose
  key has **no `/` after `prefix`**, in the same order, strictly after
  `startAfter`, streaming. Sub-directories are neither yielded nor entered, so the
  cost does not depend on what lies below them (a drop folder's big `archive/` is
  not re-read every scan). `prefix "a/"` is the children of `a/`; `prefix "a/b"` is
  `a/b.csv` but neither `a/bc/x.csv` nor `a/b/y.csv`. `Local` and `s3.Store`
  implement it; additive, so `Reader` and `List` are unchanged. Call it through
  `remote.ListDir(ctx, r, prefix, startAfter)`, which uses the backend's `ListDir`
  when present and otherwise filters `List` (correct, but walks the whole subtree).

## Writing

```go
type Writer interface {
    Put(ctx context.Context, key string, body io.Reader, size int64) error
    Delete(ctx context.Context, key string) error
}
```

It is separate from `Reader`, so a consumer of a source it must not modify depends
on `Reader` alone.

- **`Put` stores exactly `size` bytes** or nothing: a reader never sees a partial
  object, and a failed or cancelled `Put` leaves what was there. A body that is
  shorter or longer than `size` is an error; a failure reading it is returned
  wrapped. The body is streamed.
- **`Delete`** of a key that names no object succeeds.
- Keys must satisfy `ValidateObjectKey` (`ValidateKey`, no trailing `/`).
- **Local and SFTP** write a `.remote-tmp-*` file and rename it into place, create
  missing parent directories but never the root, and do not write or delete through
  a symlinked directory. A key cannot be both a file and a directory, and emptied
  directories stay. A crash can leave a temporary file, which listings hide.
- S3 takes at most 5 GiB per `Put` (no multipart); GCS uploads are not resumable.

A new backend can build on the shared pieces: `ListFS`/`ListDirFS` (listing over any
`fs.FS`), `FileObject`, `TempName`/`IsTempKey`, `ValidateObjectKey` and `NewPutBody`
(an upload body that fails before the last byte if the size is wrong).

## Local backend

```go
r, _ := remote.NewLocal("/data/in")      // keys are paths below the root
for obj, err := range r.List(ctx, "", cursor) { ... }
```

A port of a glob-driven drop-folder scan: only regular files count, an entry that
cannot be stat'ed is skipped, a symlink to a file is that file. `List` walks
sub-directories, so a glob like `*.csv` is the consumer's filter
(`path.Match("*.csv", obj.Key)` does not cross `/`); for a one-level scan that
does not read sub-folders at all, use `ListDir`. The root is opened with
`os.Root`, so no key can leave it by `..`, an absolute name or a symlink pointing
outside; symlinked directories are not followed. A missing root is an
`fs.ErrNotExist` error from `List`/`ListDir`/`Open`, which a drop-folder consumer may
treat as "nothing yet"; a root that exists but is a file matches
`errors.Is(err, syscall.ENOTDIR)` (`os.OpenRoot` alone gives only text).

`ListDir` reads exactly one directory (the prefix's directory part) and filters
its files by the rest of the prefix; it never opens a sibling or child directory.
The directory part is followed only through real directories (a symlinked
directory is not entered, as in `List`); one that does not exist, or is a file,
holds nothing; one that cannot be read is an error. A drop-folder scan is
`ListDir(ctx, "", cursor)` for the root, or `ListDir(ctx, "in/", cursor)`.

## URIs and the allow-list

`ParseURI` understands `s3://bucket/key`, `gs://bucket/key`,
`sftp://[user@]host[:port]/path`, `file:///path` and bare local paths. It is strict
because its result feeds access control: queries, fragments, passwords, control
characters, invalid UTF-8 and `.` / `..` segments (also after percent-decoding)
are errors.

`AllowPrefixes` gates a URI the consumer did not write itself (a tenant-supplied
import URL) before any call:

```go
allow := remote.AllowPrefixes{"s3://data/tenant1/", "sftp://svc@partner.example.com/inbound"}
if err := allow.Check(uri); err != nil { /* deny: errors.Is(err, remote.ErrNotAllowed) or ErrInvalidURI */ }
```

An entry matches on scheme, **whole** bucket/host (`s3://data/` never covers
`data-other`), SFTP user (an entry without one only matches URIs without one) and
a key under the entry **on a path boundary** (`tenant1/` covers `tenant1/a.csv`,
not `tenant10/a.csv`). An empty list allows nothing, an entry that does not
parse matches nothing (`Validate` reports it at startup), and a local path must
be absolute. Matching is lexical: it does not resolve symlinks.

## Testing a backend: `remotetest`

`remotetest.Run(t, newReader)` is the executable contract: order, strict
`startAfter`, prefix, pagination across several pages, empty prefix, early
stop, `Open` of present and absent keys, size/ETag stability, context
cancellation mid-listing, and a 64 MiB object streamed with a flat heap
(skipped under `-short`). For a backend that also implements `DirLister` it adds
the `ListDir` group: direct children only, name-prefix matching, `startAfter`,
pagination across pages that hold only common prefixes, empty results, early
stop and cancellation; a backend without `DirLister` skips that group. For a
`Writer` it adds put, overwrite and delete round-trips, wrong-size, failing and
cancelled bodies that must store nothing, refused keys, and a streamed 64 MiB
upload. The constructor receives the objects to create and an
`Options{PageSize}` hint, and must hand back a Reader over exactly those keys in an
isolated area, cleaning up with `t.Cleanup`. See `local_test.go` and
`s3/contract_test.go`.

## Local development

The repo-root `go.work` workspace (and its `replace`) resolves this module locally;
a consumer outside it uses a `replace` until the modules are tagged.
**Before publishing:** tag the module and pin it in dependents' `require`
(replacing the `v0.0.0` placeholder).

## Test

```sh
cd remote && go test ./...
```
