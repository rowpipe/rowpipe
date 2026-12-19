# rowpipe/remote/sftp

`github.com/rowpipe/rowpipe/remote/sftp` is the SFTP backend of
[`remote`](../README.md): `List`, `ListDir`, `Open`, `Put`, `Delete`, plus
`Rename`, which is specific to this backend.

- **Deps:** `github.com/pkg/sftp`, `golang.org/x/crypto/ssh`.
- **Module:** a sibling submodule of the rowpipe core, with its own `go.mod`.

```go
store, err := sftp.New(sftp.Config{
    Host: "partner.example.com", User: "svc",
    PrivateKey:         pemBytes,
    HostKeyFingerprint: "SHA256:...", // or KnownHostsFile
    Root:               "/inbound",
})
for obj, err := range store.List(ctx, "", lastKey) { ... }
rc, obj, err := store.Open(ctx, "2026-12-19.csv")
```

## Config

| Field | Meaning |
|---|---|
| `Host`, `User` | required |
| `Port` | default 22 |
| `Password`, `PrivateKey`, `Passphrase` | give a password or a PEM key, or both (key tried first). A password also answers keyboard-interactive |
| `KnownHostsFile`, `HostKeyFingerprint` | **exactly one is required** |
| `HostKeyAlgorithms` | which host key to ask for; see below |
| `Root` | the directory keys are relative to; empty = login directory. It must exist |
| `DialTimeout` | connect plus handshake, default 30s. Transfers are bounded by the context |

## Behavior

- **The host key is always checked.** There is no insecure option. A mismatch is
  `ErrHostKey`. With a fingerprint the server is asked for ed25519 first, as
  OpenSSH does; to pin another key type of a server that also has an ed25519 key,
  set `HostKeyAlgorithms`.
- **One connection per call** (for `Open`, until the body is closed). Add pooling
  only if a partner's server rate-limits logins.
- **A lost connection is always an error**, never a short listing or a short file.
  A download that ends before `Object.Size` is `io.ErrUnexpectedEOF`, and each
  directory listing costs one extra request to confirm the connection survived it.
- **Listing** is remote.ListFS over `Root`: a symlink to a file is that file (the
  server resolves it, so it can point outside `Root`), symlinked directories are
  not entered, an unreadable sub-directory is skipped.
- **ETag** is `"{size}-{mtimeNano}"`; SFTP modification times have one-second
  precision, so a same-size rewrite within a second keeps the ETag.
- **`Put`** uploads to a `.remote-tmp-*` file and renames it into place. With
  `posix-rename@openssh.com` (OpenSSH has it) replacement is atomic; without it the
  key is briefly absent, never partial. A connection lost mid-upload can leave the
  temporary file, which listings hide and nothing cleans up.
- **`Rename(ctx, oldKey, newKey)`** moves a file on the server without reading it,
  creating parent directories below `Root` and replacing the target as `Put`'s
  final step does. A missing `oldKey` is `ErrNotFound`. It is not part of
  `remote.Writer`.

## Test

```sh
cd remote/sftp && go test ./...
```

The contract suite runs three times against an in-process SSH server: with the
`pkg/sftp` server, without its `posix-rename` extension, and with OpenSSH's
`sftp-server` (skipped where that is not installed).
