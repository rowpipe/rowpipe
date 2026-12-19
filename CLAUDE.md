# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

`rowpipe` is a constant-memory streaming row-transform engine in Go. The pipeline is
**format-agnostic** (`Source` → `[]Stage` → `Sink`; see Architecture): CSV is the core's built-in
default `Source`/`Sink`; every other format is a pluggable adapter — a `Source` (all submodules), and
for Parquet also a typed `Sink`. The xlsx/Parquet
adapters live in **sibling submodules** (`xlsx/`, `parquet/`), each its own Go module (see
each submodule's `README.md`), so the core stays stdlib-only and a consumer pays only for the formats
it imports. Module path `github.com/rowpipe/rowpipe`; **Go 1.26** toolchain (uses recent stdlib, e.g.
`strings.SplitSeq`). The **core module has no external dependencies** (stdlib only).

## Repository layout (multi-module)

A Go multi-module repo. The **core** (`github.com/rowpipe/rowpipe`, repo root) is stdlib-only and
holds CSV, its built-in default `Source`/`Sink`. Two sibling submodules adapt non-CSV formats to
`Source` (Parquet additionally provides a typed `Sink`), each with its own `go.mod` and `README.md`:

- `xlsx/`    — Excel `.xlsx` worksheets — dep `github.com/xuri/excelize/v2` (see `xlsx/README.md`)
- `parquet/` — Parquet files, **both directions** (`Source` + the typed `Sink`) — dep `github.com/parquet-go/parquet-go` (see `parquet/README.md`)

Four more submodules are **not formats** — they move bytes, not rows:

- `remote/`      — `Reader`/`Writer` interfaces, URI parse + `AllowPrefixes`, local-FS backend, shared backend helpers, and the `remotetest` contract suite — **stdlib only, does not import the core** (see `remote/README.md`)
- `remote/s3/`   — S3-compatible (AWS, R2, MinIO) — dep `github.com/aws/aws-sdk-go-v2` (see `remote/s3/README.md`)
- `remote/gcs/`  — Google Cloud Storage over the JSON REST API — dep `golang.org/x/oauth2` (see `remote/gcs/README.md`)
- `remote/sftp/` — SFTP, host-key check mandatory — deps `github.com/pkg/sftp`, `golang.org/x/crypto` (see `remote/sftp/README.md`)

They list remote objects, open them as `io.ReadCloser` and write them whole; a consumer feeds a
stream to `rowpipe.NewReader` / `xlsx.OpenReader`. Every backend passes `remotetest.Run`, the
contract. The network backends require `remote` through a `go.work` `replace`.

Each submodule resolves the core locally through the repo-root `go.work` workspace (committed) — see
its `README.md` for the per-module dep (if any) and publish steps. Root `go build ./...` / `go test ./...`
cover the **core only**; test a submodule by `cd`-ing into it.

## Commands

```sh
go build ./...
go test ./...
go test -run TestDedupeByColumn -v
go test -bench . -benchmem -run '^$'
```

## Architecture

`Source` → `[]Stage` → `Sink`, driven by `Run` (`stage.go`); the concrete CSV `Reader`/`Writer` are
the default `Source`/`Sink`, so consumers can feed other inputs (the `xlsx/`, `parquet/`
submodules, or any custom `Source`) through the same pipeline. The `Stage` interface (`stage.go`) is the central seam: `Init(Header) → Header`
runs once to validate/reshape the header; `Process(Row) → (Row, keep, err)` runs per record. Stages
compose as **AND** in the order given.
Verbs are registered in `compile.go`: `filter` (`filter.go`), `dedupe` (`dedupe.go`),
`select`/`drop`/`rename` (`columns.go`), `validate` (`validate.go`).
Stages talk to the pipeline only through the row stream (keep/drop, reshape) — the one exception is
`validate`, which both **quarantines** every row with a failing cell (`Process` returns `keep=false`,
so the Sink receives only clean rows) and accumulates an out-of-band `Report` (exact counts + a
bounded error sample) read **after** `Run` via `Validate.Report()`, or merged across every validator
with `CollectReports(stages)` (`HasValidate(stages)` tests presence). `RowError.Row` is numbered
within the stream **reaching that validator**, so an earlier row-dropping stage shifts it off the
source line number.

### Typed-schema seam (`schema.go`)

Column types travel **beside** the rows in a `Schema` (`[]Column`), never inside them — `Row` stays
`[]string`, so the constant-memory drive loop and every text-only `Source`/`Stage`/`Sink` are
type-agnostic. Opt-in is via two optional interfaces: a `SchemaSource` declares its column types
(e.g. the Parquet reader), a `SchemaStage` maps an incoming schema to its outgoing one via
`OutSchema` (the reshaping stages `select`/`drop`/`rename`/`validate`); anything else is treated as
all-`ColString`. `FinalSchema(src, stages)` derives the schema a pipeline emits by threading the
source schema through each stage's `OutSchema` (running the same one-time `Init`). It is
**fail-safe**: if the threaded types ever disagree with the authoritative output header it degrades
to an all-text schema (`AllString`), so the typed path can never misdescribe the real columns — worst
case is the pre-typing all-string behavior. Only a typed `Sink` consults the types, parsing each cell
at encode time with the shared `Parse*` helpers (`ParseInt64`/`ParseFloat64`/`ParseBool`/
`ParseTimestampMicros`) — the single definition of what each `ColumnType` accepts, so the validate
stage and a typed sink can't drift.

## Invariants to respect

- **Row/Header ownership (the main footgun).** A `Row` passed to `Process` is **not owned** by the
  stage: the `Reader` reuses its backing array (`ReuseRecord`) and stages reuse output buffers.
  Finish with a row before the next `Read`; never retain it. Reshaping stages (`Select`/`Drop`) keep
  **one** reusable output buffer rather than allocating per row — match that pattern.
- **Constant memory is the product.** No per-row allocation or whole-file buffering in the hot path.
  The only stateful stage is `Dedupe` (its `seen` set grows with **distinct keys**, by design);
  `validate` keeps exact counts but a **bounded** error sample (`defaultSampleCap`). The one Sink
  that is **not** constant-memory is `parquet.Sink`: Parquet is columnar, so it buffers one row
  group (`SinkOptions.MaxRowsPerRowGroup`) before flushing — bounded, configurable, still
  independent of total input length.
- **Dedup keys are exact, never hashed** — joined with `\x1f` (U+001F) so distinct column tuples
  can't collide. Important for financial/HR data. Don't switch to hashing.

## Adding a stage

1. Implement the `Stage` (a new file), following the reusable-buffer convention.
2. Register it in `compile.go`: a `Verb*` constant, a case in `IsVerb`, a case in `compileOne`.
3. Front-end consumers accept any verb `IsVerb` recognizes; only a CLI needs a flag added there.

## Adding a format

A new input format is a new **submodule**, not a core change: a package exposing a constructor that
returns a type satisfying `rowpipe.Source` (`Header()` + `Read()`), with its own `go.mod` carrying the
format's dep. Follow `parquet/` for a `ReaderAt`-based source or `xlsx/` for a whole-file reader; honor
the row-ownership contract (reuse one output buffer, never retain a `Row`). Keep the format's dep in
its submodule, out of the core. A consumer wires detection/transport/encoding to it.

A new **output** format is a `rowpipe.Sink` (`Write([]string)` + `Flush()`) in the same submodule.
For a **typed** sink, construct it from `rowpipe.FinalSchema(src, stages)` (the schema the pipeline
emits) and parse each cell with the shared `Parse*` helpers (`schema.go`) at encode time; see
`parquet/sink.go`. The first `Write` is the header, validate it against the schema; map `Flush` to
the encoder's finalize/close and make it idempotent (`Run` may flush again on an error path). A
columnar sink (Parquet) is bounded-memory, not constant — document the row-group ceiling.
