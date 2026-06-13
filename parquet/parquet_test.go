package parquet

import (
	"bytes"
	"io"
	"testing"
	"time"

	pq "github.com/parquet-go/parquet-go"
	"github.com/rowpipe/rowpipe"
)

type rec struct {
	Name string `parquet:"name"`
	Age  int64  `parquet:"age"`
}

type typedRow struct {
	Name  string  `parquet:"name"`
	Count int64   `parquet:"count"`
	Score float64 `parquet:"score"`
	OK    bool    `parquet:"ok"`
}

// TestSourceSchemaPreservesTypes proves the source no longer stringifies-and-
// forgets: it reports each column's physical type so a typed Sink downstream can
// preserve it. The cells still stream as strings (TestRoundTripStringifies).
func TestSourceSchemaPreservesTypes(t *testing.T) {
	var buf bytes.Buffer
	w := pq.NewGenericWriter[typedRow](&buf)
	if _, err := w.Write([]typedRow{{Name: "a", Count: 1, Score: 2.5, OK: true}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	data := buf.Bytes()
	src, err := NewSource(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	got := map[string]rowpipe.ColumnType{}
	for _, c := range src.Schema() {
		got[c.Name] = c.Type
	}
	want := map[string]rowpipe.ColumnType{
		"name":  rowpipe.ColString,
		"count": rowpipe.ColInt,
		"score": rowpipe.ColFloat,
		"ok":    rowpipe.ColBool,
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("col %q type = %v, want %v", k, got[k], v)
		}
	}
}

// TestSourceTypesTimestamps proves the source now types TIMESTAMP columns as
// ColTimestamp and renders them RFC3339 (the form a typed Sink round-trips),
// regardless of whether the file stores millis or micros.
func TestSourceTypesTimestamps(t *testing.T) {
	type tsRec struct {
		Micros time.Time `parquet:"micros,timestamp(microsecond:utc)"`
		Millis time.Time `parquet:"millis,timestamp(millisecond:utc)"`
	}
	instant := time.Date(2021, 11, 14, 22, 13, 20, 0, time.UTC)
	var buf bytes.Buffer
	w := pq.NewGenericWriter[tsRec](&buf)
	if _, err := w.Write([]tsRec{{Micros: instant, Millis: instant}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	data := buf.Bytes()
	src, err := NewSource(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	for _, c := range src.Schema() {
		if c.Type != rowpipe.ColTimestamp {
			t.Errorf("column %q type = %v, want ColTimestamp", c.Name, c.Type)
		}
	}
	r, err := src.Read()
	if err != nil {
		t.Fatal(err)
	}
	want := "2021-11-14T22:13:20Z"
	if r[0] != want || r[1] != want {
		t.Errorf("cells = %v, want both %q", []string(r), want)
	}
}

// TestSourceTimestampScalesAndRange covers all three TIMESTAMP units and a
// far-future instant. A year-9999 sentinel (common in HR/financial data) stored
// as micros or millis overflows a naive "scale to nanos then time.Unix(0, nanos)"
// render — v*1000 / v*1e6 wraps int64 to a 19th-century instant with no error.
// micros/millis carry the sentinel; nanos carries a sub-second instant (year 9999
// is not representable in int64 nanos) to exercise that branch and its precision.
func TestSourceTimestampScalesAndRange(t *testing.T) {
	type tsRec struct {
		Micros time.Time `parquet:"micros,timestamp(microsecond:utc)"`
		Millis time.Time `parquet:"millis,timestamp(millisecond:utc)"`
		Nanos  time.Time `parquet:"nanos,timestamp(nanosecond:utc)"`
	}
	far := time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)
	sub := time.Date(2021, 11, 14, 22, 13, 20, 123456789, time.UTC)
	var buf bytes.Buffer
	w := pq.NewGenericWriter[tsRec](&buf)
	if _, err := w.Write([]tsRec{{Micros: far, Millis: far, Nanos: sub}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	data := buf.Bytes()
	src, err := NewSource(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	header := src.Header()
	r, err := src.Read()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for i, name := range header {
		got[name] = r[i]
	}
	want := map[string]string{
		"micros": "9999-12-31T23:59:59Z",
		"millis": "9999-12-31T23:59:59Z",
		"nanos":  "2021-11-14T22:13:20.123456789Z",
	}
	for name, w := range want {
		if got[name] != w {
			t.Errorf("column %q = %q, want %q", name, got[name], w)
		}
	}
}

func TestRoundTripStringifies(t *testing.T) {
	var buf bytes.Buffer
	w := pq.NewGenericWriter[rec](&buf)
	if _, err := w.Write([]rec{{"ann", 30}, {"bob", 31}}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	data := buf.Bytes()
	s, err := NewSource(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if h := s.Header(); h[0] != "name" || h[1] != "age" {
		t.Fatalf("header = %v", h)
	}
	var rows [][]string
	for {
		r, err := s.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, append([]string(nil), r...))
	}
	if len(rows) != 2 || rows[0][0] != "ann" || rows[0][1] != "30" || rows[1][1] != "31" {
		t.Fatalf("rows = %v", rows)
	}
}
