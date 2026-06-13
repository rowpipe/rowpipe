package parquet

import (
	"fmt"
	"io"
	"reflect"
	"strings"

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
// Every column is written optional, so an empty cell encodes as null. Cells are
// parsed to their declared type at encode time with the same scalar parsers the
// validate stage uses (rowpipe.ParseInt64/Float64/Bool/ParseTimestampMicros); a
// cell that does not parse fails the run rather than being silently coerced.
type Sink struct {
	header   rowpipe.Header
	types    []rowpipe.ColumnType
	w        *pq.GenericWriter[any]
	row      pq.Row
	headered bool
	closed   bool
}

// NewSink returns a Sink writing a Parquet file to out, with one column per
// entry of sc in that order. sc is the typed schema the pipeline emits, from
// rowpipe.FinalSchema(src, stages). The first record handed to Write must be the
// header (Run sends it); it is validated against sc and not written as data.
//
// It rejects a column name containing a comma, double quote, or backslash: the
// schema is built through a struct tag, which those characters break. Such names
// do not occur in the tabular data this targets; reshape the header upstream if
// one does.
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
	types := make([]rowpipe.ColumnType, len(sc))
	for i, c := range sc {
		types[i] = c.Type
	}
	return &Sink{
		header: sc.Header(),
		types:  types,
		w:      pq.NewGenericWriter[any](out, schema, pq.MaxRowsPerRowGroup(maxRows)),
		row:    make(pq.Row, 0, len(sc)),
	}, nil
}

// Write receives the header on its first call (validated against the schema, not
// written) and one row per call thereafter, encoding each into the current row
// group. The []string is not retained past the call.
func (s *Sink) Write(rec []string) error {
	if !s.headered {
		s.headered = true
		if len(rec) != len(s.header) {
			return fmt.Errorf("parquet: header has %d columns, schema has %d", len(rec), len(s.header))
		}
		for i, name := range rec {
			if name != s.header[i] {
				return fmt.Errorf("parquet: header column %d is %q, schema has %q", i, name, s.header[i])
			}
		}
		return nil
	}
	if len(rec) != len(s.types) {
		return fmt.Errorf("parquet: row has %d columns, schema has %d", len(rec), len(s.types))
	}
	s.row = s.row[:0]
	for i, cell := range rec {
		v, err := value(cell, s.types[i], i)
		if err != nil {
			return fmt.Errorf("parquet: column %q (%s): %w", s.header[i], s.types[i], err)
		}
		s.row = append(s.row, v)
	}
	_, err := s.w.WriteRows([]pq.Row{s.row})
	return err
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

// value parses cell into a Parquet value for the column's type at index i. An
// empty cell is null (definition level 0); a present value is definition level 1
// (every column is optional). Repetition level is always 0 — the schema is flat.
func value(cell string, t rowpipe.ColumnType, i int) (pq.Value, error) {
	if cell == "" {
		return pq.NullValue().Level(0, 0, i), nil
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
		return pq.ByteArrayValue([]byte(cell)).Level(0, 1, i), nil
	}
}

// buildSchema derives an ordered Parquet schema from sc. parquet.Group sorts its
// columns alphabetically, which would reorder output, so the schema is built
// from a reflect.StructOf whose field order — and thus column order — matches sc.
// Each field carries a *T (optional) and a parquet struct tag naming the column.
func buildSchema(sc rowpipe.Schema) (*pq.Schema, error) {
	fields := make([]reflect.StructField, len(sc))
	for i, c := range sc {
		if err := validColumnName(c.Name); err != nil {
			return nil, err
		}
		fields[i] = reflect.StructField{
			Name: fmt.Sprintf("F%d", i),
			Type: goType(c.Type),
			Tag:  reflect.StructTag(fmt.Sprintf("parquet:%q", tagOptions(c.Name, c.Type))),
		}
	}
	return pq.SchemaOf(reflect.New(reflect.StructOf(fields)).Interface()), nil
}

// goType is the pointer Go type whose Parquet mapping carries the column's
// physical type. Pointers make every column optional; the logical type for
// ColTimestamp comes from the struct tag (tagOptions), not the Go type.
func goType(t rowpipe.ColumnType) reflect.Type {
	switch t {
	case rowpipe.ColInt, rowpipe.ColTimestamp:
		return reflect.TypeFor[*int64]()
	case rowpipe.ColFloat:
		return reflect.TypeFor[*float64]()
	case rowpipe.ColBool:
		return reflect.TypeFor[*bool]()
	default:
		return reflect.TypeFor[*string]()
	}
}

// tagOptions is the parquet struct tag for a column: its name, the timestamp
// logical type for ColTimestamp (microseconds, UTC-normalized — the form
// ParseTimestampMicros emits), and optional so empty cells encode as null.
func tagOptions(name string, t rowpipe.ColumnType) string {
	if t == rowpipe.ColTimestamp {
		return name + ",timestamp(microsecond:utc),optional"
	}
	return name + ",optional"
}

// validColumnName rejects names that would corrupt the struct tag the schema is
// built from: a comma ends the parquet column name, and a quote or backslash
// breaks the Go struct-tag encoding.
func validColumnName(name string) error {
	if name == "" {
		return fmt.Errorf("parquet: empty column name")
	}
	if i := strings.IndexAny(name, `,"\`); i >= 0 {
		return fmt.Errorf("parquet: column name %q contains unsupported character %q", name, name[i])
	}
	return nil
}
