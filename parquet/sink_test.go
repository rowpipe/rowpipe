package parquet

import (
	"bytes"
	"io"
	"testing"

	pq "github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"
	"github.com/rowpipe/rowpipe"
)

// drive feeds a sink the way rowpipe.Run does: header first, then rows, then
// Flush. It returns the encoded Parquet bytes (and any error mid-stream).
func drive(t *testing.T, sc rowpipe.Schema, opts SinkOptions, rows [][]string) ([]byte, error) {
	t.Helper()
	var buf bytes.Buffer
	sink, err := NewSink(&buf, sc, opts)
	if err != nil {
		return nil, err
	}
	if err := sink.Write(sc.Header()); err != nil {
		return nil, err
	}
	for _, r := range rows {
		if err := sink.Write(r); err != nil {
			return buf.Bytes(), err
		}
	}
	if err := sink.Flush(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func readAll(t *testing.T, data []byte) (rowpipe.Header, [][]string) {
	t.Helper()
	src, err := NewSource(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("NewSource: %v", err)
	}
	defer src.Close()
	header := append(rowpipe.Header(nil), src.Header()...)
	var rows [][]string
	for {
		r, err := src.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		rows = append(rows, append([]string(nil), r...))
	}
	return header, rows
}

func TestSinkRoundTrip(t *testing.T) {
	sc := rowpipe.Schema{
		{Name: "id", Type: rowpipe.ColInt},
		{Name: "name", Type: rowpipe.ColString},
		{Name: "score", Type: rowpipe.ColFloat},
		{Name: "ok", Type: rowpipe.ColBool},
	}
	in := [][]string{
		{"1", "ann", "2.5", "true"},
		{"2", "bob", "-3", "false"},
	}
	data, err := drive(t, sc, SinkOptions{}, in)
	if err != nil {
		t.Fatal(err)
	}
	header, rows := readAll(t, data)
	if got := []string(header); got[0] != "id" || got[1] != "name" || got[2] != "score" || got[3] != "ok" {
		t.Fatalf("header = %v", got)
	}
	if len(rows) != 2 {
		t.Fatalf("got %d rows, want 2", len(rows))
	}
	if rows[0][0] != "1" || rows[0][1] != "ann" || rows[0][2] != "2.5" || rows[0][3] != "true" {
		t.Errorf("row0 = %v", rows[0])
	}
	if rows[1][0] != "2" || rows[1][1] != "bob" || rows[1][2] != "-3" || rows[1][3] != "false" {
		t.Errorf("row1 = %v", rows[1])
	}
}

func TestSinkNulls(t *testing.T) {
	sc := rowpipe.Schema{
		{Name: "id", Type: rowpipe.ColInt},
		{Name: "note", Type: rowpipe.ColString},
		{Name: "score", Type: rowpipe.ColFloat},
	}
	data, err := drive(t, sc, SinkOptions{}, [][]string{{"1", "", ""}})
	if err != nil {
		t.Fatal(err)
	}
	_, rows := readAll(t, data)
	if len(rows) != 1 || rows[0][0] != "1" || rows[0][1] != "" || rows[0][2] != "" {
		t.Fatalf("rows = %v (empty cells should round-trip as nulls)", rows)
	}
}

func TestSinkRowGroupBoundary(t *testing.T) {
	sc := rowpipe.Schema{{Name: "id", Type: rowpipe.ColInt}}
	in := [][]string{{"1"}, {"2"}, {"3"}, {"4"}, {"5"}}
	data, err := drive(t, sc, SinkOptions{MaxRowsPerRowGroup: 2}, in)
	if err != nil {
		t.Fatal(err)
	}
	pf, err := pq.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	if n := len(pf.RowGroups()); n < 2 {
		t.Errorf("row groups = %d, want >1 (MaxRowsPerRowGroup=2 over 5 rows)", n)
	}
	_, rows := readAll(t, data)
	if len(rows) != 5 {
		t.Fatalf("got %d rows, want 5", len(rows))
	}
}

func TestSinkParseFailure(t *testing.T) {
	sc := rowpipe.Schema{{Name: "id", Type: rowpipe.ColInt}}
	_, err := drive(t, sc, SinkOptions{}, [][]string{{"not-an-int"}})
	if err == nil {
		t.Fatal("expected an error writing a non-int cell to a ColInt column")
	}
}

func TestSinkHeaderMismatch(t *testing.T) {
	sc := rowpipe.Schema{{Name: "id", Type: rowpipe.ColInt}}
	var buf bytes.Buffer
	sink, err := NewSink(&buf, sc, SinkOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.Write([]string{"wrong"}); err == nil {
		t.Fatal("expected an error when the header disagrees with the schema")
	}
}

// TestSinkAcceptsSpecialColumnNames pins that names containing characters a Go
// struct tag can't carry (comma, quote, backslash, space) are written and read
// back verbatim — the schema is built through the parquet Node API, not a tag.
func TestSinkAcceptsSpecialColumnNames(t *testing.T) {
	names := []string{"a,b", `a"b`, `a\b`, "with space"}
	sc := make(rowpipe.Schema, len(names))
	row := make([]string, len(names))
	for i, n := range names {
		sc[i] = rowpipe.Column{Name: n, Type: rowpipe.ColString}
		row[i] = n
	}
	data, err := drive(t, sc, SinkOptions{}, [][]string{row})
	if err != nil {
		t.Fatal(err)
	}
	header, rows := readAll(t, data)
	for i, n := range names {
		if header[i] != n {
			t.Errorf("header[%d] = %q, want %q", i, header[i], n)
		}
		if rows[0][i] != n {
			t.Errorf("row[%d] = %q, want %q", i, rows[0][i], n)
		}
	}
}

func TestSinkRejectsEmptyColumnName(t *testing.T) {
	sc := rowpipe.Schema{{Name: "", Type: rowpipe.ColString}}
	if _, err := NewSink(io.Discard, sc, SinkOptions{}); err == nil {
		t.Fatal("expected NewSink to reject an empty column name")
	}
}

// TestSinkTimestampFarFutureRoundTrip pins that a TIMESTAMP instant outside
// RFC3339's 0000-9999 year range — year 10000 (a valid int64-micros value) and a
// BCE instant — survives Parquet -> sink -> Parquet, instead of aborting the run
// when ParseTimestampMicros re-parses the source's rendered cell.
func TestSinkTimestampFarFutureRoundTrip(t *testing.T) {
	sc := rowpipe.Schema{{Name: "at", Type: rowpipe.ColTimestamp}}
	want := []string{"10000-01-01T00:00:00Z", "-0001-12-31T23:59:59Z"}
	rows := make([][]string, len(want))
	for i, w := range want {
		rows[i] = []string{w}
	}
	data, err := drive(t, sc, SinkOptions{}, rows)
	if err != nil {
		t.Fatal(err)
	}
	src, err := NewSource(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	for i, w := range want {
		r, err := src.Read()
		if err != nil {
			t.Fatalf("row %d: %v", i, err)
		}
		if r[0] != w {
			t.Errorf("row %d = %q, want %q", i, r[0], w)
		}
	}
}

func TestSinkEmptySchema(t *testing.T) {
	if _, err := NewSink(io.Discard, rowpipe.Schema{}, SinkOptions{}); err == nil {
		t.Fatal("expected NewSink to reject an empty schema")
	}
}

func TestSinkRejectsDuplicateColumns(t *testing.T) {
	sc := rowpipe.Schema{
		{Name: "x", Type: rowpipe.ColInt},
		{Name: "x", Type: rowpipe.ColString},
	}
	if _, err := NewSink(io.Discard, sc, SinkOptions{}); err == nil {
		t.Fatal("expected NewSink to reject duplicate column names")
	}
}

// TestSinkBlankTypedCellNulls pins that a whitespace-only cell in a typed column
// is nulled rather than fed to the parser, matching the validate stage which
// trims before its blank-skip — otherwise a validate-approved "  " would abort
// the run. A blank cell in a string column is preserved verbatim.
func TestSinkBlankTypedCellNulls(t *testing.T) {
	sc := rowpipe.Schema{
		{Name: "qty", Type: rowpipe.ColInt},
		{Name: "note", Type: rowpipe.ColString},
	}
	data, err := drive(t, sc, SinkOptions{}, [][]string{{"  ", "  "}})
	if err != nil {
		t.Fatal(err)
	}
	_, rows := readAll(t, data)
	if len(rows) != 1 || rows[0][0] != "" {
		t.Fatalf("rows = %v, want the blank int cell nulled", rows)
	}
	if rows[0][1] != "  " {
		t.Errorf("string cell = %q, want %q (whitespace preserved verbatim)", rows[0][1], "  ")
	}
}

func TestSinkWriteAfterFlush(t *testing.T) {
	sc := rowpipe.Schema{{Name: "id", Type: rowpipe.ColInt}}
	var buf bytes.Buffer
	sink, err := NewSink(&buf, sc, SinkOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := sink.Write(sc.Header()); err != nil {
		t.Fatal(err)
	}
	if err := sink.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := sink.Write([]string{"1"}); err == nil {
		t.Fatal("expected an error writing after flush")
	}
}

// TestSinkPreservesColumnOrder pins that output columns follow the schema order,
// not parquet.Group's alphabetical sort (the reason buildSchema uses a struct).
func TestSinkPreservesColumnOrder(t *testing.T) {
	sc := rowpipe.Schema{
		{Name: "zebra", Type: rowpipe.ColString},
		{Name: "apple", Type: rowpipe.ColInt},
		{Name: "mango", Type: rowpipe.ColFloat},
	}
	data, err := drive(t, sc, SinkOptions{}, [][]string{{"z", "1", "2.0"}})
	if err != nil {
		t.Fatal(err)
	}
	header, _ := readAll(t, data)
	want := []string{"zebra", "apple", "mango"}
	for i, name := range want {
		if header[i] != name {
			t.Errorf("column %d = %q, want %q (order must be preserved)", i, header[i], name)
		}
	}
}

func TestSinkTimestampLogicalType(t *testing.T) {
	sc := rowpipe.Schema{{Name: "at", Type: rowpipe.ColTimestamp}}
	data, err := drive(t, sc, SinkOptions{}, [][]string{{"2021-11-14T22:13:20Z"}})
	if err != nil {
		t.Fatal(err)
	}
	pf, err := pq.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	lt := pf.Schema().Fields()[0].Type().LogicalType()
	if lt == nil {
		t.Fatalf("column 'at' is not a TIMESTAMP logical type: %v", pf.Schema())
	}
	ts, ok := lt.Value.(*format.TimestampType)
	if !ok {
		t.Fatalf("column 'at' is not a TIMESTAMP logical type: %v", pf.Schema())
	}
	if _, isMicros := ts.Unit.Value.(*format.MicroSeconds); !ts.IsAdjustedToUTC || !isMicros {
		t.Errorf("timestamp not (micros, utc): %+v", ts)
	}
}

// TestSinkTimestampRoundTrip closes the loop: a ColTimestamp cell written by the
// sink reads back through the source as the same instant, typed ColTimestamp.
// Inputs are UTC-normalized, and an empty cell round-trips as null.
func TestSinkTimestampRoundTrip(t *testing.T) {
	sc := rowpipe.Schema{{Name: "at", Type: rowpipe.ColTimestamp}}
	data, err := drive(t, sc, SinkOptions{}, [][]string{
		{"2021-11-14T22:13:20Z"},
		{"2021-11-14T17:13:20-05:00"}, // same instant, different zone
		{""},                          // null
	})
	if err != nil {
		t.Fatal(err)
	}
	src, err := NewSource(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if got := src.Schema()[0].Type; got != rowpipe.ColTimestamp {
		t.Fatalf("readback type = %v, want ColTimestamp", got)
	}
	want := []string{"2021-11-14T22:13:20Z", "2021-11-14T22:13:20Z", ""}
	for i, w := range want {
		r, err := src.Read()
		if err != nil {
			t.Fatalf("row %d: %v", i, err)
		}
		if r[0] != w {
			t.Errorf("row %d = %q, want %q", i, r[0], w)
		}
	}
}

// TestSinkPipelineRoundTrip is the headline use case: Parquet in → transform →
// Parquet out, types preserved, schema computed by rowpipe.FinalSchema.
func TestSinkPipelineRoundTrip(t *testing.T) {
	var inBuf bytes.Buffer
	w := pq.NewGenericWriter[typedRow](&inBuf)
	if _, err := w.Write([]typedRow{
		{Name: "ann", Count: 1, Score: 2.5, OK: true},
		{Name: "bob", Count: 2, Score: 3.5, OK: false},
		{Name: "ann", Count: 1, Score: 2.5, OK: true},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	inData := inBuf.Bytes()

	src, err := NewSource(bytes.NewReader(inData), int64(len(inData)))
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	stages, err := rowpipe.Compile([]rowpipe.StageSpec{
		{Verb: "dedupe", Arg: "name"},
		{Verb: "select", Arg: "name,count,score"},
	})
	if err != nil {
		t.Fatal(err)
	}
	sc, err := rowpipe.FinalSchema(src, stages)
	if err != nil {
		t.Fatal(err)
	}

	var outBuf bytes.Buffer
	sink, err := NewSink(&outBuf, sc, SinkOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stats, err := rowpipe.Run(src, stages, sink)
	if err != nil {
		t.Fatal(err)
	}
	if stats.RowsOut != 2 {
		t.Fatalf("RowsOut = %d, want 2 (dedupe on name)", stats.RowsOut)
	}

	header, rows := readAll(t, outBuf.Bytes())
	if got := []string(header); len(got) != 3 || got[0] != "name" || got[1] != "count" || got[2] != "score" {
		t.Fatalf("header = %v, want [name count score]", got)
	}
	if len(rows) != 2 || rows[0][0] != "ann" || rows[0][1] != "1" || rows[0][2] != "2.5" {
		t.Fatalf("rows = %v", rows)
	}

	// The output's count/score columns must still be typed, not flattened to text.
	out2, err := NewSource(bytes.NewReader(outBuf.Bytes()), int64(outBuf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	defer out2.Close()
	got := map[string]rowpipe.ColumnType{}
	for _, c := range out2.Schema() {
		got[c.Name] = c.Type
	}
	if got["count"] != rowpipe.ColInt || got["score"] != rowpipe.ColFloat {
		t.Errorf("output types not preserved: %v", got)
	}
}
