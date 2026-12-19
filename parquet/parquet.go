// Package parquet adapts Parquet to rowpipe in both directions: a streaming
// Source that reads one row at a time so an arbitrarily large file never loads
// whole, and a typed Sink (sink.go). Every value is stringified to match
// rowpipe's all-strings row model — TIMESTAMP columns in the RFC3339 form a
// typed Sink round-trips back to the same instant (the other logical types stay
// in their raw text form).
package parquet

import (
	"fmt"
	"io"
	"strconv"
	"time"

	pq "github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
	"github.com/rowpipe/rowpipe"
)

const batchSize = 256

// Source streams a Parquet file row by row, stringifying every value. It also
// reports the file's physical column types (Schema), so a typed Sink downstream
// preserves them instead of re-flattening to text — the cells are still streamed
// as strings, the schema rides alongside.
type Source struct {
	header rowpipe.Header
	schema rowpipe.Schema
	ts     []tsScale
	groups []pq.RowGroup
	gi     int
	rows   pq.Rows
	batch  []pq.Row
	n, i   int
	out    rowpipe.Row
}

// NewSource opens the Parquet file readable at r (of the given byte size) and
// returns a streaming Source over its rows. Parquet needs random access for its
// footer, hence io.ReaderAt rather than io.Reader. It rejects any nested or
// repeated column: the all-strings projection keeps one value per column, so a
// repeated column would silently lose data — flatten the schema.
func NewSource(r io.ReaderAt, size int64) (*Source, error) {
	pf, err := pq.OpenFile(r, size)
	if err != nil {
		return nil, fmt.Errorf("parquet: %w", err)
	}
	fields := pf.Schema().Fields()
	header := make(rowpipe.Header, 0, len(fields))
	schema := make(rowpipe.Schema, 0, len(fields))
	ts := make([]tsScale, 0, len(fields))
	for _, fld := range fields {
		if !fld.Leaf() || fld.Repeated() {
			return nil, fmt.Errorf("parquet: column %q is nested or repeated; flatten to a flat scalar schema", fld.Name())
		}
		header = append(header, fld.Name())
		schema = append(schema, rowpipe.Column{Name: fld.Name(), Type: columnType(fld.Type())})
		ts = append(ts, timestampScale(fld.Type()))
	}
	return &Source{
		header: header,
		schema: schema,
		ts:     ts,
		groups: pf.RowGroups(),
		batch:  make([]pq.Row, batchSize),
		out:    make(rowpipe.Row, len(header)),
	}, nil
}

func (s *Source) Header() rowpipe.Header { return s.header }

// Schema reports the file's physical column types so a typed Sink preserves them.
func (s *Source) Schema() rowpipe.Schema { return s.schema }

// columnType maps a Parquet leaf's physical kind to the ColumnType its stringified
// cell round-trips into. A TIMESTAMP logical column is typed ColTimestamp and its
// cell is rendered as RFC3339 (see formatTimestamp), so a typed Sink re-encodes it
// to the same instant. Decimal/Date/Time logical columns stringify (via valueString)
// into forms the scalar parsers don't reconstruct, so they stay text — typed
// date/decimal passthrough is a follow-up.
// Unsigned integers also stay text: valueString renders an INT physical value with
// signed FormatInt, so a uint64 above math.MaxInt64 would stringify negative; typing
// it ColInt would bake that wrong value into a typed column, so it keeps the
// pre-typing text form instead.
func columnType(t pq.Type) rowpipe.ColumnType {
	if lt := t.LogicalType(); lt != nil {
		switch v := lt.Value.(type) {
		case *format.TimestampType:
			return rowpipe.ColTimestamp
		case *format.DecimalType, *format.DateType, *format.TimeType:
			return rowpipe.ColString
		case *format.IntType:
			if !v.IsSigned {
				return rowpipe.ColString
			}
		}
	}
	switch t.Kind() {
	case pq.Boolean:
		return rowpipe.ColBool
	case pq.Int32, pq.Int64:
		return rowpipe.ColInt
	case pq.Float, pq.Double:
		return rowpipe.ColFloat
	default:
		return rowpipe.ColString
	}
}

// tsScale is a TIMESTAMP column's stored time unit, or notTimestamp for any other
// column. It is precomputed per column (timestampScale) because a pq.Value carries
// only its physical kind (INT64), not the logical unit needed to render the instant.
type tsScale uint8

const (
	notTimestamp tsScale = iota
	scaleMillis
	scaleMicros
	scaleNanos
)

// timestampScale reports the time unit of a TIMESTAMP leaf, or notTimestamp.
func timestampScale(t pq.Type) tsScale {
	lt := t.LogicalType()
	if lt == nil {
		return notTimestamp
	}
	ts, ok := lt.Value.(*format.TimestampType)
	if !ok {
		return notTimestamp
	}
	switch ts.Unit.Value.(type) {
	case *format.MilliSeconds:
		return scaleMillis
	case *format.NanoSeconds:
		return scaleNanos
	default:
		return scaleMicros
	}
}

// formatTimestamp renders a TIMESTAMP column's physical int64 (in its stored unit)
// as the RFC3339 UTC text ParseTimestampMicros parses, so a typed Sink re-encodes
// it to the same instant. The value is read as a UTC instant regardless of the
// column's isAdjustedToUTC flag (there is no zone to recover for local timestamps);
// the round-trip preserves the numeric instant either way. Sub-microsecond
// precision survives in the text but truncates to micros when a ColTimestamp cell
// is re-encoded — micros is the canonical ColTimestamp resolution.
func formatTimestamp(v int64, scale tsScale) string {
	var t time.Time
	switch scale {
	case scaleMillis:
		t = time.UnixMilli(v)
	case scaleNanos:
		t = time.Unix(0, v)
	default:
		t = time.UnixMicro(v)
	}
	return t.UTC().Format(time.RFC3339Nano)
}

// Close releases the active row-group reader. Read closes each reader as it is
// drained, so this only matters on early termination (a pipeline error or
// caller abandoning the stream before io.EOF).
func (s *Source) Close() error {
	if s.rows == nil {
		return nil
	}
	err := s.rows.Close()
	s.rows = nil
	return err
}

func (s *Source) Read() (rowpipe.Row, error) {
	for s.i >= s.n {
		if s.rows == nil {
			if s.gi >= len(s.groups) {
				return nil, io.EOF
			}
			s.rows = pq.NewRowGroupRowReader(s.groups[s.gi])
			s.gi++
		}
		n, err := s.rows.ReadRows(s.batch)
		s.n, s.i = n, 0
		if n == 0 {
			_ = s.rows.Close()
			s.rows = nil
			if err != nil && err != io.EOF {
				return nil, fmt.Errorf("parquet: read: %w", err)
			}
			continue
		}
		// n>0 with io.EOF: the EOF resurfaces on the next ReadRows call.
	}
	row := s.batch[s.i]
	s.i++
	clearRow(s.out)
	for _, v := range row {
		ci := v.Column()
		if ci < 0 || ci >= len(s.out) {
			continue
		}
		if scale := s.ts[ci]; scale != notTimestamp && !v.IsNull() {
			s.out[ci] = formatTimestamp(v.Int64(), scale)
		} else {
			s.out[ci] = valueString(v)
		}
	}
	return s.out, nil
}

func valueString(v pq.Value) string {
	if v.IsNull() {
		return ""
	}
	switch v.Kind() {
	case pq.Boolean:
		return strconv.FormatBool(v.Boolean())
	case pq.Int32:
		return strconv.FormatInt(int64(v.Int32()), 10)
	case pq.Int64:
		return strconv.FormatInt(v.Int64(), 10)
	case pq.Float:
		return strconv.FormatFloat(float64(v.Float()), 'g', -1, 32)
	case pq.Double:
		return strconv.FormatFloat(v.Double(), 'g', -1, 64)
	case pq.ByteArray, pq.FixedLenByteArray:
		return string(v.ByteArray())
	default:
		return v.String()
	}
}

func clearRow(r rowpipe.Row) {
	for i := range r {
		r[i] = ""
	}
}
