//go:build oapi

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/wa-pis/draft_fastapi_gen/go-postgres-writer/internal/oapi"
)

type oapiUnreadBody struct{ reads int }

func (b *oapiUnreadBody) Read([]byte) (int, error) {
	b.reads++
	return 0, errors.New("request body must not be read before validation")
}

func (*oapiUnreadBody) Close() error { return nil }

type oapiLazyBody struct {
	pattern    []byte
	total      int64
	read       int64
	entered    bool
	earlyReads int
}

func (b *oapiLazyBody) Read(p []byte) (int, error) {
	if !b.entered {
		b.earlyReads++
		return 0, errors.New("generated transport pre-read body before handler entry")
	}
	if b.read == b.total {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), b.total-b.read))
	for i := range p[:n] {
		p[i] = b.pattern[(b.read+int64(i))%int64(len(b.pattern))]
	}
	b.read += int64(n)
	return n, nil
}

func (*oapiLazyBody) Close() error { return nil }

type oapiStreamingSink struct {
	oapi.ServerInterface
	accept func(http.ResponseWriter, *http.Request, oapi.UploadId)
	list   func(http.ResponseWriter, *http.Request, oapi.UploadId, oapi.ListUploadRowsParams)
}

func (s oapiStreamingSink) UploadNdjson(w http.ResponseWriter, r *http.Request, id oapi.UploadId) {
	s.accept(w, r, id)
}

func (s oapiStreamingSink) ListUploadRows(w http.ResponseWriter, r *http.Request, id oapi.UploadId, params oapi.ListUploadRowsParams) {
	s.list(w, r, id, params)
}

func TestOAPIPassesBodyToHandlerBeforeEOF(t *testing.T) {
	const uploadBytes = int64(5 * 1024 * 1024 * 1024)
	const sampleBytes = 128 * 1024
	const id = "20000000-0000-4000-8000-000000000001"
	token := strings.Repeat("x", 32)
	app := &application{s: settings{APIToken: token, MaxUploadBytes: uploadBytes}}
	body := &oapiLazyBody{
		total:   uploadBytes,
		pattern: []byte(`{"integer":9007199254740993123456789,"decimal":0.12345678901234567890123456789,"escaped":"\u0061"}` + "\r\n"),
	}
	sink := oapiStreamingSink{accept: func(w http.ResponseWriter, r *http.Request, uploadID oapi.UploadId) {
		body.entered = true
		if uploadID.String() != id || r.Body != body {
			t.Fatal("generated transport changed the upload ID or replaced the request body")
		}
		// Consume one bounded portion, while the remaining 5 GiB input stays unread.
		got := make([]byte, sampleBytes)
		if _, err := io.ReadFull(r.Body, got); err != nil {
			t.Fatal(err)
		}
		for start := 0; start < len(got); start += len(body.pattern) {
			end := min(start+len(body.pattern), len(got))
			if !bytes.Equal(got[start:end], body.pattern[:end-start]) {
				t.Fatal("NDJSON bytes changed before the streaming handler")
			}
		}
		w.WriteHeader(http.StatusCreated)
	}}
	mux := http.NewServeMux()
	handler := oapi.HandlerWithOptions(sink, oapi.StdHTTPServerOptions{
		BaseRouter: oapiRouteMux{ServeMux: mux, app: app},
		ErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) {
			t.Fatalf("valid streaming request rejected by generated binding: %v", err)
		},
	})
	r := httptest.NewRequest(http.MethodPut, "/v1/uploads/"+id, body)
	r.ContentLength = uploadBytes
	r.Header.Set("Content-Length", strconv.FormatInt(uploadBytes, 10))
	r.Header.Set("Authorization", "Bearer "+token)
	r.Header.Set("Content-Type", "application/x-ndjson")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if w.Code != http.StatusCreated || !body.entered || body.read != sampleBytes || body.earlyReads != 0 {
		t.Fatalf("streaming handler did not receive the original lazy body: status=%d, entered=%t, read=%d/%d, earlyReads=%d", w.Code, body.entered, body.read, body.total, body.earlyReads)
	}
}

func TestOAPIPreservesFirstRepeatedQueryValue(t *testing.T) {
	const id = "20000000-0000-4000-8000-000000000001"
	token := strings.Repeat("x", 32)
	app := &application{s: settings{APIToken: token}}
	called := false
	sink := oapiStreamingSink{list: func(w http.ResponseWriter, r *http.Request, uploadID oapi.UploadId, params oapi.ListUploadRowsParams) {
		called = true
		if uploadID.String() != id || r.PathValue("upload_id") != id {
			t.Fatal("accepted UUID form was not canonicalized before generated binding")
		}
		if params.Limit == nil || *params.Limit != 1 || params.AfterRowNumber == nil || *params.AfterRowNumber != 0 || params.Offset != nil {
			t.Fatalf("generated binding changed repeated scalar query values: %+v", params)
		}
		limit, _, after, err := parsePosition(r)
		if err != nil || limit != 1 || after == nil || *after != 0 {
			t.Fatal("generated binding and core pagination disagree")
		}
		w.WriteHeader(http.StatusNoContent)
	}}
	mux := http.NewServeMux()
	handler := oapi.HandlerWithOptions(sink, oapi.StdHTTPServerOptions{
		BaseRouter: oapiRouteMux{ServeMux: mux, app: app},
		ErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) {
			t.Fatalf("previously accepted query rejected by generated binding: %v", err)
		},
	})
	r := httptest.NewRequest(http.MethodGet, "/v1/uploads/"+strings.ReplaceAll(id, "-", "")+"/rows?limit=1&limit=2&after_row_number=0&after_row_number=3", nil)
	r.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	if !called || w.Code != http.StatusNoContent {
		t.Fatalf("request did not reach generated handler: called=%t, status=%d", called, w.Code)
	}
}

func TestOAPIEarlyRejectionsDoNotReadLargeBody(t *testing.T) {
	const uploadBytes = int64(5 * 1024 * 1024 * 1024)
	const id = "20000000-0000-4000-8000-000000000001"
	token := strings.Repeat("x", 32)
	app := &application{s: settings{APIToken: token, MaxUploadBytes: uploadBytes}}
	tests := []struct {
		name, method, path, auth, media, encoding string
		size                                      int64
		want                                      int
		wantPathUUID                              bool
	}{
		{"auth_before_uuid", http.MethodPut, "/v1/uploads/not-a-uuid", "", "application/x-ndjson", "", uploadBytes, 401, false},
		{"auth_before_query", http.MethodGet, "/v1/uploads/" + id + "/rows?limit=bad", "", "", "", uploadBytes, 401, false},
		{"auth_before_uuid_and_query", http.MethodGet, "/v1/uploads/not-a-uuid/rows?limit=bad", "wrong", "", "", uploadBytes, 401, false},
		{"uuid_before_body", http.MethodPut, "/v1/uploads/not-a-uuid", token, "application/x-ndjson", "", uploadBytes, 422, true},
		{"uuid_before_query", http.MethodGet, "/v1/uploads/not-a-uuid/rows?limit=bad", token, "", "", uploadBytes, 422, true},
		{"uuid_form_before_query", http.MethodGet, "/v1/uploads/URN:UUID:" + id + "/rows?limit=bad", token, "", "", uploadBytes, 422, true},
		{"query_before_database", http.MethodGet, "/v1/uploads/" + id + "/rows?limit=bad", token, "", "", uploadBytes, 422, false},
		{"media_before_body", http.MethodPut, "/v1/uploads/" + id, token, "application/json", "", uploadBytes, 415, false},
		{"encoding_before_body", http.MethodPut, "/v1/uploads/" + id, token, "application/x-ndjson", "gzip", uploadBytes, 415, false},
		{"length_before_body", http.MethodPut, "/v1/uploads/" + id, token, "application/x-ndjson", "", uploadBytes + 1, 413, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// A declared 5 GiB body needs no allocation; any pre-read fails immediately.
			body := &oapiUnreadBody{}
			r := httptest.NewRequest(tc.method, tc.path, body)
			r.ContentLength = tc.size
			r.Header.Set("Content-Length", strconv.FormatInt(tc.size, 10))
			if tc.auth != "" {
				r.Header.Set("Authorization", "Bearer "+tc.auth)
			}
			if tc.media != "" {
				r.Header.Set("Content-Type", tc.media)
			}
			if tc.encoding != "" {
				r.Header.Set("Content-Encoding", tc.encoding)
			}
			w := httptest.NewRecorder()
			selectedHandler(app).ServeHTTP(w, r)
			if w.Code != tc.want {
				t.Fatalf("status %d, want %d: %s", w.Code, tc.want, w.Body.String())
			}
			if body.reads != 0 {
				t.Fatalf("early rejection read the request body %d times", body.reads)
			}
			if tc.want == 401 && w.Header().Get("WWW-Authenticate") != "Bearer" {
				t.Fatal("authentication challenge was lost by generated transport")
			}
			if tc.wantPathUUID {
				var result struct {
					Detail []struct {
						Loc []string `json:"loc"`
					} `json:"detail"`
				}
				if json.Unmarshal(w.Body.Bytes(), &result) != nil || len(result.Detail) != 1 || strings.Join(result.Detail[0].Loc, ".") != "path.upload_id" {
					t.Fatalf("UUID validation did not precede query binding: %s", w.Body.String())
				}
			}
		})
	}
}
