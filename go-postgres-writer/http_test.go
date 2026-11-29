package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func TestAuthAndValidationBeforeDatabase(t *testing.T) {
	token := strings.Repeat("x", 32)
	app := &application{s: settings{APIToken: token, MaxUploadBytes: 64}}
	tests := []struct {
		method, path, body, auth, media, encoding string
		want                                      int
	}{
		{"GET", "/health/live", "", "", "", "", 200},
		{"GET", "/health/ready", "", "", "", "", 401},
		{"GET", "/v1/uploads/nope", "", token, "", "", 422},
		{"PUT", "/v1/uploads/20000000-0000-4000-8000-000000000001", "{}", token, "application/json", "", 415},
		{"PUT", "/v1/uploads/20000000-0000-4000-8000-000000000001", "{}", token, "application/x-ndjson", "gzip", 415},
		{"PUT", "/v1/uploads/20000000-0000-4000-8000-000000000001", strings.Repeat("x", 65), token, "application/x-ndjson", "", 413},
		{"GET", "/v1/uploads/20000000-0000-4000-8000-000000000001/rows?offset=0&after_row_number=0", "", token, "", "", 422},
		{"GET", "/v1/uploads/20000000-0000-4000-8000-000000000001/rows?limit=0", "", token, "", "", 422},
		{"GET", "/v1/uploads/20000000-0000-4000-8000-000000000001/rows?limit=1001", "", token, "", "", 422},
	}
	for _, tc := range tests {
		t.Run(tc.method+tc.path+tc.media+tc.encoding, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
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
				t.Fatalf("status %d, want %d, body=%s", w.Code, tc.want, w.Body.String())
			}
		})
	}
}

func TestEmbeddedContractMatchesPaths(t *testing.T) {
	app := &application{}
	w := httptest.NewRecorder()
	selectedHandler(app).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/openapi.json", nil))
	var contract struct {
		OpenAPI string         `json:"openapi"`
		Paths   map[string]any `json:"paths"`
	}
	if json.Unmarshal(w.Body.Bytes(), &contract) != nil || contract.OpenAPI != "3.1.0" {
		t.Fatal("invalid OpenAPI")
	}
	for _, path := range []string{"/health/live", "/health/ready", "/v1/uploads/{upload_id}", "/v1/uploads/{upload_id}/rows", "/v1/uploads/{upload_id}/rows/stream"} {
		if _, ok := contract.Paths[path]; !ok {
			t.Fatalf("missing path %s", path)
		}
	}
}

func TestSettings(t *testing.T) {
	for _, e := range os.Environ() {
		if strings.HasPrefix(e, "WRITER_") {
			name, _, _ := strings.Cut(e, "=")
			t.Setenv(name, "")
			os.Unsetenv(name)
		}
	}
	t.Setenv("WRITER_DATABASE_URL", "postgresql://writer:local@localhost/db")
	t.Setenv("WRITER_API_TOKEN", strings.Repeat("a", 32))
	s, err := loadSettings()
	if err != nil || s.PoolSize != 4 || s.Prefetch != 8 || s.MaxUploadBytes != 5*1024*1024*1024 {
		t.Fatalf("defaults %v %v", s, err)
	}
	for _, test := range []struct{ key, value string }{
		{"WRITER_POOL_SIZE", "0"}, {"WRITER_POOL_SIZE", "33"}, {"WRITER_MAX_UPLOAD_BYTES", "-1"},
		{"WRITER_UPLOAD_TIMEOUT_SECONDS", "NaN"}, {"WRITER_READ_TIMEOUT_SECONDS", "Inf"},
		{"WRITER_MAX_LINE_BYTES", "0"}, {"WRITER_EXPORT_PREFETCH_HARD_LIMIT", "true"},
		{"WRITER_API_TOKEN", "short"}, {"WRITER_DATABASE_URL", "http://localhost/db"},
	} {
		t.Run(test.key+test.value, func(t *testing.T) {
			t.Setenv(test.key, test.value)
			if _, err := loadSettings(); err == nil {
				t.Fatal("accepted invalid configuration")
			}
		})
	}
}

func TestParseUploadIDMatchesPythonUUIDForms(t *testing.T) {
	canonical := "20000000-0000-4000-8000-000000000abc"
	for _, input := range []string{
		canonical, strings.ToUpper(canonical), strings.ReplaceAll(canonical, "-", ""),
		"{" + canonical + "}", "urn:uuid:" + canonical,
	} {
		t.Run(input, func(t *testing.T) {
			id, err := parseUploadID(input)
			if err != nil || id.String() != canonical {
				t.Fatalf("UUID form rejected or changed: %v %v", id, err)
			}
		})
	}
	if id, err := parseUploadID("00000000-0000-0000-0000-000000000000"); err != nil || !id.Valid {
		t.Fatal("nil UUID is a valid UUID")
	}
	for _, input := range []string{
		"", "not-a-uuid", strings.ReplaceAll(canonical, "-", "x"),
		"2000000-00000-4000-8000-000000000abc", "é" + canonical[1:],
		" " + canonical + " ", "URN:UUID:" + canonical,
		"{" + strings.ReplaceAll(canonical, "-", "") + "}",
		"urn:uuid:" + strings.ReplaceAll(canonical, "-", ""), "urn:uuid:{" + canonical + "}",
	} {
		t.Run(input, func(t *testing.T) {
			if _, err := parseUploadID(input); err == nil {
				t.Fatal("invalid UUID was accepted")
			}
		})
	}
}

func TestUUIDValidationResponseHasStructuredDetails(t *testing.T) {
	token := strings.Repeat("x", 32)
	app := &application{s: settings{APIToken: token}}
	for _, route := range []struct{ method, suffix string }{
		{http.MethodPut, ""}, {http.MethodGet, ""},
		{http.MethodGet, "/rows"}, {http.MethodGet, "/rows/stream"},
	} {
		for _, id := range []string{"not-a-uuid", "20000000x0000x4000x8000x000000000abc"} {
			t.Run(route.method+route.suffix+id, func(t *testing.T) {
				request := httptest.NewRequest(route.method, "/v1/uploads/"+id+route.suffix, nil)
				request.Header.Set("Authorization", "Bearer "+token)
				response := httptest.NewRecorder()
				selectedHandler(app).ServeHTTP(response, request)
				if response.Code != 422 || response.Header().Get("Content-Type") != "application/json" {
					t.Fatalf("unexpected response: %d %s", response.Code, response.Body.String())
				}
				var body struct {
					Detail []struct {
						Loc  []string `json:"loc"`
						Msg  string   `json:"msg"`
						Type string   `json:"type"`
					} `json:"detail"`
				}
				if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil || len(body.Detail) != 1 {
					t.Fatalf("response does not satisfy structured ValidationError: %s", response.Body.String())
				}
				detail := body.Detail[0]
				if strings.Join(detail.Loc, ".") != "path.upload_id" || detail.Msg == "" || detail.Type != "uuid_parsing" {
					t.Fatalf("invalid UUID validation details: %+v", detail)
				}
			})
		}
	}
}
