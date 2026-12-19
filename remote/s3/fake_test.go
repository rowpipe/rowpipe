package s3

import (
	"crypto/md5"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeS3 is just enough of the S3 REST API (path-style ListObjectsV2, GetObject,
// PutObject and DeleteObject) to check what this package puts on the wire and how it reacts to responses.
type fakeS3 struct {
	bucket  string
	mu      sync.Mutex
	objects map[string]string // key -> body
	reqs    []recordedRequest

	ignoreStartAfter bool // behave like a server that does not implement start-after
	ignoreDelimiter  bool // likewise for delimiter: list everything flat
	rawKeys          bool // ignore encoding-type=url and send keys as they are
	failStatus       int  // when set, answer every request with this status and failCode
	failCode         string
}

type recordedRequest struct {
	method string
	path   string
	query  url.Values
	header http.Header
}

func newFakeS3(t *testing.T, bucket string, keys ...string) (*fakeS3, *httptest.Server) {
	t.Helper()
	f := &fakeS3{bucket: bucket, objects: map[string]string{}}
	for _, k := range keys {
		f.objects[k] = "body of " + k
	}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, srv
}

func (f *fakeS3) requests() []recordedRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]recordedRequest(nil), f.reqs...)
}

func (f *fakeS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.reqs = append(f.reqs, recordedRequest{r.Method, r.URL.Path, r.URL.Query(), r.Header.Clone()})
	f.mu.Unlock()

	if f.failStatus != 0 {
		writeError(w, f.failStatus, f.failCode)
		return
	}
	rest, ok := strings.CutPrefix(r.URL.Path, "/"+f.bucket)
	if !ok {
		writeError(w, http.StatusNotFound, "NoSuchBucket")
		return
	}
	if rest == "" || rest == "/" {
		f.list(w, r)
		return
	}
	key := strings.TrimPrefix(rest, "/")
	switch r.Method {
	case http.MethodPut:
		data, err := io.ReadAll(r.Body)
		if err != nil || int64(len(data)) != r.ContentLength {
			return // an aborted upload stores nothing
		}
		f.mu.Lock()
		f.objects[key] = string(data)
		f.mu.Unlock()
		return
	case http.MethodDelete:
		f.mu.Lock()
		delete(f.objects, key)
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
		return
	}
	body, ok := f.objects[key]
	if !ok {
		writeError(w, http.StatusNotFound, "NoSuchKey")
		return
	}
	sum := md5.Sum([]byte(body))
	w.Header().Set("ETag", `"`+hex.EncodeToString(sum[:])+`"`)
	w.Header().Set("Last-Modified", time.Date(2026, 12, 19, 1, 2, 3, 0, time.UTC).Format(http.TimeFormat))
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	_, _ = w.Write([]byte(body))
}

func writeError(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	if code != "" {
		fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>fake %s</Message></Error>`, code, code)
	}
}

type listResult struct {
	XMLName               xml.Name `xml:"ListBucketResult"`
	Name                  string
	Prefix                string
	KeyCount              int
	MaxKeys               int
	IsTruncated           bool
	NextContinuationToken string `xml:",omitempty"`
	EncodingType          string `xml:",omitempty"`
	Contents              []listContent
	CommonPrefixes        []listCommonPrefix
}

type listContent struct {
	Key          string
	LastModified string
	ETag         string
	Size         int
}

type listCommonPrefix struct {
	Prefix string
}

// listItem is one entry of a page: an object, or a common prefix when a delimiter
// rolled a sub-tree up.
type listItem struct {
	name     string
	isPrefix bool
}

func (f *fakeS3) list(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	maxKeys := 1000
	if v := q.Get("max-keys"); v != "" {
		maxKeys, _ = strconv.Atoi(v)
	}
	prefix, delimiter := q.Get("prefix"), q.Get("delimiter")
	if f.ignoreDelimiter {
		delimiter = ""
	}
	afterKey, skipPrefix := "", ""
	if tok := q.Get("continuation-token"); tok != "" {
		switch {
		case strings.HasPrefix(tok, "key:"):
			afterKey = strings.TrimPrefix(tok, "key:")
		case strings.HasPrefix(tok, "cp:"):
			afterKey = strings.TrimPrefix(tok, "cp:")
			skipPrefix = afterKey // everything rolled into that common prefix is already served
		}
	} else if !f.ignoreStartAfter {
		afterKey = q.Get("start-after")
	}
	var keys []string
	for k := range f.objects {
		if strings.HasPrefix(k, prefix) && k > afterKey && (skipPrefix == "" || !strings.HasPrefix(k, skipPrefix)) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	var items []listItem
	for _, k := range keys {
		if delimiter != "" {
			if idx := strings.Index(k[len(prefix):], delimiter); idx >= 0 {
				cp := k[:len(prefix)+idx+len(delimiter)]
				if n := len(items); n == 0 || !items[n-1].isPrefix || items[n-1].name != cp {
					items = append(items, listItem{name: cp, isPrefix: true})
				}
				continue
			}
		}
		items = append(items, listItem{name: k})
	}

	res := listResult{Name: f.bucket, Prefix: prefix, MaxKeys: maxKeys}
	if len(items) > maxKeys {
		items = items[:maxKeys]
		res.IsTruncated = true
		last := items[len(items)-1]
		if last.isPrefix {
			res.NextContinuationToken = "cp:" + last.name
		} else {
			res.NextContinuationToken = "key:" + last.name
		}
	}
	encode := q.Get("encoding-type") == "url" && !f.rawKeys
	if encode {
		res.EncodingType = "url"
	}
	wire := func(k string) string {
		if encode {
			return url.QueryEscape(k)
		}
		return k
	}
	for _, it := range items {
		if it.isPrefix {
			res.CommonPrefixes = append(res.CommonPrefixes, listCommonPrefix{Prefix: wire(it.name)})
			continue
		}
		sum := md5.Sum([]byte(f.objects[it.name]))
		res.Contents = append(res.Contents, listContent{
			Key:          wire(it.name),
			LastModified: "2026-12-19T01:02:03.000Z",
			ETag:         `"` + hex.EncodeToString(sum[:]) + `"`,
			Size:         len(f.objects[it.name]),
		})
	}
	res.KeyCount = len(items)
	w.Header().Set("Content-Type", "application/xml")
	_, _ = w.Write([]byte(xml.Header))
	_ = xml.NewEncoder(w).Encode(res)
}
