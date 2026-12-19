package gcs

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeGCS is the part of the Cloud Storage JSON API this package uses: list (with
// startOffset, delimiter and page tokens), get metadata and media, simple upload and
// delete. Object contents are kept on disk, so the streaming tests measure the
// client's heap rather than the server's.
type fakeGCS struct {
	bucket string
	dir    string

	mu         sync.Mutex
	objects    map[string]fakeObject
	generation int64
	reqs       []recordedRequest

	failStatus int                        // when set, answer every request with this status
	onMedia    func(f *fakeGCS, n string) // runs before a media request is served
}

type fakeObject struct {
	file       string
	size       int64
	generation int64
	updated    time.Time
}

type recordedRequest struct {
	method string
	path   string // still escaped
	query  url.Values
	header http.Header
}

func newFakeGCS(t *testing.T, bucket string) (*fakeGCS, *httptest.Server) {
	t.Helper()
	f := &fakeGCS{bucket: bucket, dir: t.TempDir(), objects: map[string]fakeObject{}}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, srv
}

func (f *fakeGCS) requests() []recordedRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.reqs)
}

// store writes body to disk and publishes it as name only when it arrived whole.
func (f *fakeGCS) store(name string, body io.Reader, wantSize int64) (fakeObject, error) {
	file, err := os.CreateTemp(f.dir, "obj")
	if err != nil {
		return fakeObject{}, err
	}
	defer file.Close()
	n, err := io.Copy(file, body)
	if err == nil && wantSize >= 0 && n != wantSize {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		os.Remove(file.Name())
		return fakeObject{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.generation++
	obj := fakeObject{file: file.Name(), size: n, generation: 1_700_000_000_000 + f.generation,
		updated: time.Date(2026, 12, 19, 1, 2, 3, 456_000_000, time.UTC)}
	f.objects[name] = obj
	return obj, nil
}

func (f *fakeGCS) get(name string) (fakeObject, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	obj, ok := f.objects[name]
	return obj, ok
}

func resource(name string, o fakeObject) map[string]any {
	return map[string]any{
		"name":       name,
		"size":       strconv.FormatInt(o.size, 10),
		"updated":    o.updated.Format(time.RFC3339Nano),
		"generation": strconv.FormatInt(o.generation, 10),
	}
}

func writeError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": status, "message": message}})
}

func (f *fakeGCS) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.EscapedPath()
	f.mu.Lock()
	f.reqs = append(f.reqs, recordedRequest{r.Method, path, r.URL.Query(), r.Header.Clone()})
	failStatus := f.failStatus
	f.mu.Unlock()
	if failStatus != 0 {
		writeError(w, failStatus, "fake failure")
		return
	}

	list := "/storage/v1/b/" + f.bucket + "/o"
	switch {
	case path == "/upload"+list && r.Method == http.MethodPost && r.URL.Query().Get("uploadType") == "media":
		name := r.URL.Query().Get("name")
		obj, err := f.store(name, r.Body, r.ContentLength)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		_ = json.NewEncoder(w).Encode(resource(name, obj))
	case path == list && r.Method == http.MethodGet:
		f.list(w, r)
	case strings.HasPrefix(path, list+"/"):
		f.object(w, r, strings.TrimPrefix(path, list+"/"))
	default:
		writeError(w, http.StatusNotFound, "The specified bucket does not exist.")
	}
}

func (f *fakeGCS) object(w http.ResponseWriter, r *http.Request, escaped string) {
	// The object name is one path segment: a literal "/" means the client did not
	// encode it, which the real service answers with 404.
	name, err := url.PathUnescape(escaped)
	if err != nil || strings.Contains(escaped, "/") {
		writeError(w, http.StatusNotFound, "Not Found")
		return
	}
	isMedia := r.URL.Query().Get("alt") == "media"
	if isMedia && f.onMedia != nil {
		f.onMedia(f, name)
	}
	obj, ok := f.get(name)
	if !ok {
		writeError(w, http.StatusNotFound, "No such object: "+f.bucket+"/"+name)
		return
	}
	switch {
	case r.Method == http.MethodDelete:
		f.mu.Lock()
		delete(f.objects, name)
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case isMedia:
		if want := r.URL.Query().Get("ifGenerationMatch"); want != "" && want != strconv.FormatInt(obj.generation, 10) {
			writeError(w, http.StatusPreconditionFailed, "conditionNotMet")
			return
		}
		file, err := os.Open(obj.file)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		defer file.Close()
		w.Header().Set("Content-Length", strconv.FormatInt(obj.size, 10))
		_, _ = io.Copy(w, file)
	default:
		_ = json.NewEncoder(w).Encode(resource(name, obj))
	}
}

func (f *fakeGCS) list(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	maxResults := 1000
	if v := q.Get("maxResults"); v != "" {
		maxResults, _ = strconv.Atoi(v)
	}
	prefix, delimiter := q.Get("prefix"), q.Get("delimiter")
	start, token := q.Get("startOffset"), q.Get("pageToken")

	f.mu.Lock()
	defer f.mu.Unlock()
	var names []string
	for name := range f.objects {
		if strings.HasPrefix(name, prefix) && name >= start {
			names = append(names, name)
		}
	}
	slices.Sort(names)

	// Entries are objects and, with a delimiter, rolled-up prefixes; both count
	// toward maxResults. The token is the last entry served.
	var items []map[string]any
	var prefixes []string
	count, last, next := 0, "", ""
	for _, name := range names {
		entry, isPrefix := name, false
		if delimiter != "" {
			if i := strings.Index(name[len(prefix):], delimiter); i >= 0 {
				entry, isPrefix = name[:len(prefix)+i+len(delimiter)], true
			}
		}
		if entry <= token || entry == last {
			continue
		}
		if count == maxResults {
			next = last
			break
		}
		last = entry
		count++
		if isPrefix {
			prefixes = append(prefixes, entry)
		} else {
			items = append(items, resource(name, f.objects[name]))
		}
	}
	res := map[string]any{}
	if items != nil {
		res["items"] = items
	}
	if prefixes != nil {
		res["prefixes"] = prefixes
	}
	if next != "" {
		res["nextPageToken"] = next
	}
	_ = json.NewEncoder(w).Encode(res)
}
