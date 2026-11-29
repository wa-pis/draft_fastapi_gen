//go:build oapi

package main

import (
	"net/http"
	"strings"

	"github.com/wa-pis/draft_fastapi_gen/go-postgres-writer/internal/oapi"
)

func selectedHandler(app *application) http.Handler { return app.oapiHandler() }

type oapiServer struct{ app *application }

var _ oapi.ServerInterface = oapiServer{}

func (s oapiServer) CheckLiveness(w http.ResponseWriter, r *http.Request) {
	s.app.live(w, r)
}

func (s oapiServer) CheckReadiness(w http.ResponseWriter, r *http.Request) {
	s.app.ready(w, r)
}

func (s oapiServer) GetUploadReceipt(w http.ResponseWriter, r *http.Request, _ oapi.UploadId) {
	s.app.lookup(w, r)
}

func (s oapiServer) UploadNdjson(w http.ResponseWriter, r *http.Request, _ oapi.UploadId) {
	// Keep the original body reader and the core's bounded parser/COPY pipeline.
	s.app.upload(w, r)
}

func (s oapiServer) ListUploadRows(w http.ResponseWriter, r *http.Request, _ oapi.UploadId, _ oapi.ListUploadRowsParams) {
	// The core emits PostgreSQL's JSON text without converting numbers to float64.
	s.app.page(w, r)
}

func (s oapiServer) StreamUploadRows(w http.ResponseWriter, r *http.Request, _ oapi.UploadId) {
	s.app.stream(w, r)
}

// Generated parameter binding precedes its HandlerMiddlewares. Wrap route
// registration so authentication and the existing UUID/query semantics run first.
type oapiRouteMux struct {
	*http.ServeMux
	app *application
}

func (m oapiRouteMux) HandleFunc(pattern string, handler func(http.ResponseWriter, *http.Request)) {
	if pattern == "GET /health/live" {
		m.ServeMux.HandleFunc(pattern, handler)
		return
	}
	validated := func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(pattern, "{upload_id}") {
			_, name, ok := uploadID(w, r)
			if !ok {
				return
			}
			r.SetPathValue("upload_id", name)
		}
		if strings.HasSuffix(pattern, "/rows") {
			if _, _, _, err := parsePosition(r); err != nil {
				detail(w, 422, err.Error())
				return
			}
			query := r.URL.Query()
			changed := false
			for _, key := range []string{"limit", "offset", "after_row_number"} {
				if len(query[key]) > 1 {
					// The original scalar parser uses the first occurrence.
					query[key] = query[key][:1]
					changed = true
				}
			}
			if changed {
				url := *r.URL
				url.RawQuery = query.Encode()
				r.URL = &url
			}
		}
		handler(w, r)
	}
	m.ServeMux.HandleFunc(pattern, m.app.auth(validated))
}

func (a *application) oapiHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /openapi.json", a.openapi)
	return oapi.HandlerWithOptions(oapiServer{app: a}, oapi.StdHTTPServerOptions{
		BaseRouter: oapiRouteMux{ServeMux: mux, app: a},
		ErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) {
			detail(w, 422, "invalid query parameter")
		},
	})
}
