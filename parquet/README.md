# rowpipe/parquet

`github.com/rowpipe/rowpipe/parquet` adapts Parquet to rowpipe in **both
directions**: a `Source` that reads a file row by row, and a typed `Sink` that
writes one.

- **`NewSource`** streams a Parquet file one row at a time, so an arbitrarily
  large file never loads whole. Every value is stringified to match rowpipe's
  all-strings row model; a nested or repeated column is rejected (flatten the
  schema or use `jsonl`).
- **`NewSink`** encodes the pipeline's output as Parquet, preserving column
  **types** (int/float/bool/timestamp) instead of flattening to text.

- **Dep:** `github.com/parquet-go/parquet-go`
- **Module:** a sibling submodule of the rowpipe core, with its own `go.mod`.

## Sink

```go
src, _ := parquet.NewSource(r, size)          // or any rowpipe.Source
stages, _ := rowpipe.Compile(specs)

sc, _ := rowpipe.FinalSchema(src, stages)     // the typed schema the pipeline emits
sink, _ := parquet.NewSink(out, sc, parquet.SinkOptions{MaxRowsPerRowGroup: 50_000})

stats, _ := rowpipe.Run(src, stages, sink)    // Parquet → transform → Parquet, types kept
```

The sink is built from `rowpipe.FinalSchema(src, stages)` — the column types the
pipeline emits — and parses each string cell back to its physical type at encode
time with the core scalar parsers, so a Parquet → transform → Parquet run keeps
its types rather than degrading to text through a CSV round-trip.

**Memory.** Unlike the CSV sink, this one is **bounded-memory, not
constant-memory**: Parquet is columnar, so the encoder buffers one row group
(`SinkOptions.MaxRowsPerRowGroup`, default 50k rows) before flushing. Peak memory
is independent of total input length but scales with the row-group size — larger
groups compress better, smaller groups lower the ceiling.

**Type mapping.** `int`→INT64, `float`→DOUBLE, `bool`→BOOLEAN,
`timestamp`→TIMESTAMP(micros, UTC); everything else (and the logical types the
source keeps as text — decimal/date/unsigned) is a UTF8 string column. Every
column is written optional, so an empty cell encodes as null. A cell that does
not parse to its declared type fails the run rather than being silently coerced.

**Timestamps round-trip.** The sink writes a typed `TIMESTAMP(micros, UTC)`
column, and the source reads any `TIMESTAMP` column (millis/micros/nanos) back as
a typed `ColTimestamp` rendered RFC3339 — so Parquet → transform → Parquet
preserves the instant. Cells are UTC-normalized; sub-microsecond precision
truncates to micros (the canonical `ColTimestamp` resolution). `DATE`/`TIME`/
`DECIMAL` and unsigned-integer logical columns still pass through as text.

**Caveats.** A column name containing a comma, double quote, or backslash is
rejected (the schema is built through a struct tag those characters break) —
reshape the header upstream.

## Local development

The repo-root `go.work` workspace resolves the core locally, so this submodule
builds against the in-repo core from anywhere in the repo. **Before publishing:**
pin a tagged core version in `require` (replacing the `v0.0.0` placeholder).

## Test

```sh
cd parquet && go test ./...
```
