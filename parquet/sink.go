package parquet

import (
	"fmt"
	"io"
	"strings"
	"unsafe"

	pq "github.com/parquet-go/parquet-go"
	"github.com/rowpipe/rowpipe"
)

// defaultMaxRowsPerRowGroup bounds how many rows buffer in memory before a row
// group is flushed. Parquet is columnar, so a Sink is bounded-memory — O(row
// group) — not constant-memory like the CSV writer; this knob sets the ceiling.
const defaultMaxRowsPerRowGroup = 50_000

// SinkOptions configure a Parquet Sink.
type SinkOptions struct {
	// MaxRowsPerRowGroup bounds how many rows buffer in memory before a row group
	// is flushed to the output. Larger groups compress better and read faster;
	// smaller groups lower the memory ceiling. Zero uses the package default.
	MaxRowsPerRowGroup int64
}

// Sink encodes the rowpipe stream as a Parquet file, the typed counterpart to
// the core's CSV Writer: it reads the column types from the Schema it is built
// with and writes real typed columns (int/float/bool/timestamp) instead of
// re-flattening every value to text. Build it from rowpipe.FinalSchema(src,
// stages) so the types the pipeline emits are preserved end to end.
//
// Unlike the CSV sink, a Parquet sink is bounded-memory, not constant-memory:
// the columnar encoder buffers one row group (SinkOptions.MaxRowsPerRowGroup
// rows) before flushing. Peak memory is independent of total input length but
// scales with the configured row-group size.
//
// Every column is written optional; a blank cell (empty or whitespace) in a
// typed column encodes as null, while a string column keeps its bytes verbatim.
// Cells are parsed to their declared type at encode time with the same scalar
// parsers the validate stage uses (rowpipe.ParseInt64/Float64/Bool/ParseTimestampMicros);
// a cell that does not parse fails the run rather than being silently coerced.
type Sink struct {
	sc       rowpipe.Schema
	w        *pq.GenericWriter[any]
	row      pq.Row
	batch    [1]pq.Row
	headered bool
	closed   bool
}

// NewSink returns a Sink writing a Parquet file to out, with one column per
// entry of sc in that order. sc is the typed schema the pipeline emits, from
// rowpipe.FinalSchema(src, stages). The first record handed to Write must be the
// header (Run sends it); it is validated against sc and not written as data.
//
// A column with an empty name is rejected; any other name is preserved verbatim.
func NewSink(out io.Writer, sc rowpipe.Schema, opts SinkOptions) (*Sink, error) {
	if len(sc) == 0 {
		return nil, fmt.Errorf("parquet: cannot build a sink from an empty schema")
	}
	schema, err := buildSchema(sc)
	if err != nil {
		return nil, err
	}
	maxRows := opts.MaxRowsPerRowGroup
	if maxRows <= 0 {
		maxRows = defaultMaxRowsPerRowGroup
	}
	return &Sink{
		sc:  sc,
		w:   pq.NewGenericWriter[any](out, schema, pq.MaxRowsPerRowGroup(maxRows)),
		row: make(pq.Row, 0, len(sc)),
	}, nil
}

// Write receives the header on its first call (validated against the schema, not
// written) and one row per call thereafter, encoding each into the current row
// group. The []string is not retained past the call.
func (s *Sink) Write(rec []string) error {
	if s.closed {
		return fmt.Errorf("parquet: write after flush")
	}
	if !s.headered {
		s.headered = true
		if len(rec) != len(s.sc) {
			return fmt.Errorf("parquet: header has %d columns, schema has %d", len(rec), len(s.sc))
		}
		for i, name := range rec {
			if name != s.sc[i].Name {
				return fmt.Errorf("parquet: header column %d is %q, schema has %q", i, name, s.sc[i].Name)
			}
		}
		return nil
	}
	if len(rec) != len(s.sc) {
		return fmt.Errorf("parquet: row has %d columns, schema has %d", len(rec), len(s.sc))
	}
	s.row = s.row[:0]
	for i, cell := range rec {
		v, err := value(cell, s.sc[i].Type, i)
		if err != nil {
			return fmt.Errorf("parquet: column %q (%s): %w", s.sc[i].Name, s.sc[i].Type, err)
		}
		s.row = append(s.row, v)
	}
	s.batch[0] = s.row
	if _, err := s.w.WriteRows(s.batch[:]); err != nil {
		return fmt.Errorf("parquet: writing row: %w", err)
	}
	return nil
}

// Flush finalizes the Parquet file (footer and trailing magic) by closing the
// underlying writer. Run calls it once at end of stream; a second call is a
// no-op so the error-path flush in Run cannot double-close.
func (s *Sink) Flush() error {
	if s.closed {
		return nil
	}
	s.closed = true
	return s.w.Close()
}

// value parses cell into a Parquet value for the column's type at index i. A
// blank cell (empty or all-whitespace) in a typed column is null (definition
// level 0), matching the validate stage's blank-skip and the trimming Parse*
// helpers; a string column keeps its bytes verbatim. A present value is
// definition level 1 (every column is optional). Repetition level is always 0 —
// the schema is flat.
func value(cell string, t rowpipe.ColumnType, i int) (pq.Value, error) {
	if t != rowpipe.ColString {
		trimmed := strings.TrimSpace(cell)
		if trimmed == "" {
			return pq.NullValue().Level(0, 0, i), nil
		}
		cell = trimmed
	}
	switch t {
	case rowpipe.ColInt:
		n, err := rowpipe.ParseInt64(cell)
		if err != nil {
			return pq.Value{}, err
		}
		return pq.Int64Value(n).Level(0, 1, i), nil
	case rowpipe.ColFloat:
		f, err := rowpipe.ParseFloat64(cell)
		if err != nil {
			return pq.Value{}, err
		}
		return pq.DoubleValue(f).Level(0, 1, i), nil
	case rowpipe.ColBool:
		b, err := rowpipe.ParseBool(cell)
		if err != nil {
			return pq.Value{}, err
		}
		return pq.BooleanValue(b).Level(0, 1, i), nil
	case rowpipe.ColTimestamp:
		micros, err := rowpipe.ParseTimestampMicros(cell)
		if err != nil {
			return pq.Value{}, err
		}
		return pq.Int64Value(micros).Level(0, 1, i), nil
	default:
		// Alias the string's bytes instead of copying ([]byte(cell)): WriteRows
		// copies them into its own column buffer synchronously before Write
		// returns (and cell, owned by the caller's row, outlives that), so the
		// alias is never retained or mutated. This is how parquet-go builds string
		// values internally (makeValueString).
		return pq.ByteArrayValue(unsafe.Slice(unsafe.StringData(cell), len(cell))).Level(0, 1, i), nil
	}
}

// buildSchema derives an ordered Parquet schema from sc. parquet.Group orders its
// columns alphabetically, which would reorder output, so the columns are wrapped
// in an orderedGroup that yields them in sc's order. Each is an optional leaf
// (leafNode), so a blank cell encodes as null. Names are taken verbatim — unlike
// the struct-tag route this replaced, a comma/quote/backslash in a column name is
// not special, so no real column name is rejected.
func buildSchema(sc rowpipe.Schema) (*pq.Schema, error) {
	group := make(pq.Group, len(sc))
	order := make([]string, len(sc))
	for i, c := range sc {
		if c.Name == "" {
			return nil, fmt.Errorf("parquet: empty column name")
		}
		if _, dup := group[c.Name]; dup {
			return nil, fmt.Errorf("parquet: duplicate column %q would produce an ambiguous schema", c.Name)
		}
		group[c.Name] = leafNode(c.Type)
		order[i] = c.Name
	}
	return pq.NewSchema("rowpipe", orderedGroup{Group: group, order: order}), nil
}

// leafNode is the optional Parquet leaf for a column type: int on INT64, float on
// DOUBLE, bool on BOOLEAN, timestamp on INT64 carrying the micros-UTC logical type
// ParseTimestampMicros emits, and everything else a UTF8 string. Optional lets a
// blank cell encode as null.
func leafNode(t rowpipe.ColumnType) pq.Node {
	switch t {
	case rowpipe.ColInt:
		return pq.Optional(pq.Leaf(pq.Int64Type))
	case rowpipe.ColFloat:
		return pq.Optional(pq.Leaf(pq.DoubleType))
	case rowpipe.ColBool:
		return pq.Optional(pq.Leaf(pq.BooleanType))
	case rowpipe.ColTimestamp:
		return pq.Optional(pq.Timestamp(pq.Microsecond))
	default:
		return pq.Optional(pq.String())
	}
}

// orderedGroup is a parquet.Group (whose Fields sort alphabetically) that instead
// yields its fields in a fixed order, so output columns follow the pipeline's
// schema rather than a name sort. It reuses Group's field machinery and overrides
// only the ordering.
type orderedGroup struct {
	pq.Group
	order []string
}

func (g orderedGroup) Fields() []pq.Field {
	byName := make(map[string]pq.Field, len(g.Group))
	for _, f := range g.Group.Fields() {
		byName[f.Name()] = f
	}
	fields := make([]pq.Field, len(g.order))
	for i, name := range g.order {
		fields[i] = byName[name]
	}
	return fields
}
