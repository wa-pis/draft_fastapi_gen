package main

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

const maxPageBytes = 16 * 1024 * 1024
const chunkBytes = 128 * 1024

type application struct {
	s    settings
	pool *pgxpool.Pool
}

func jsonResponse(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
func detail(w http.ResponseWriter, status int, message string) {
	jsonResponse(w, status, map[string]any{"detail": message})
}
func writerError(w http.ResponseWriter, err error, id string) {
	var api *apiError
	if !errors.As(err, &api) {
		api = unavailable()
	}
	body := map[string]any{"error": api.Code, "message": api.Message}
	if id != "" {
		body["upload_id"] = id
	}
	jsonResponse(w, api.Status, body)
}

func (a *application) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		scheme, token, found := strings.Cut(r.Header.Get("Authorization"), " ")
		if !found || !strings.EqualFold(scheme, "bearer") || subtle.ConstantTimeCompare([]byte(token), []byte(a.s.APIToken)) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			detail(w, 401, "Valid Bearer token required")
			return
		}
		next(w, r)
	}
}

func parseUploadID(value string) (pgtype.UUID, error) {
	var id pgtype.UUID
	invalid := errors.New("Invalid upload_id")
	switch len(value) {
	case 45:
		if !strings.HasPrefix(value, "urn:uuid:") {
			return id, invalid
		}
		value = value[9:]
	case 38:
		if value[0] != '{' || value[37] != '}' {
			return id, invalid
		}
		value = value[1:37]
	case 32, 36:
	default:
		return id, invalid
	}
	// pgx strips separator positions without checking them; reject malformed UUIDs first.
	if len(value) == 36 && (value[8] != '-' || value[13] != '-' || value[18] != '-' || value[23] != '-') {
		return id, invalid
	}
	if id.Scan(value) != nil || !id.Valid {
		return pgtype.UUID{}, invalid
	}
	return id, nil
}

func uploadID(w http.ResponseWriter, r *http.Request) (pgtype.UUID, string, bool) {
	id, err := parseUploadID(r.PathValue("upload_id"))
	if err != nil {
		jsonResponse(w, 422, map[string]any{"detail": []map[string]any{{
			"loc": []string{"path", "upload_id"}, "msg": "Input should be a valid UUID", "type": "uuid_parsing",
		}}})
		return id, "", false
	}
	b := id.Bytes
	canonical := fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
	return id, canonical, true
}

func (a *application) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health/live", a.live)
	mux.HandleFunc("GET /openapi.json", a.openapi)
	mux.HandleFunc("GET /health/ready", a.auth(a.ready))
	mux.HandleFunc("PUT /v1/uploads/{upload_id}", a.auth(a.upload))
	mux.HandleFunc("GET /v1/uploads/{upload_id}", a.auth(a.lookup))
	mux.HandleFunc("GET /v1/uploads/{upload_id}/rows", a.auth(a.page))
	mux.HandleFunc("GET /v1/uploads/{upload_id}/rows/stream", a.auth(a.stream))
	return mux
}

func (a *application) live(w http.ResponseWriter, r *http.Request) {
	jsonResponse(w, 200, map[string]string{"status": "ok"})
}

func (a *application) openapi(w http.ResponseWriter, r *http.Request) {
	contract, _ := assets.ReadFile("openapi.json")
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(contract)
}

func (a *application) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), a.s.CommandTimeout)
	defer cancel()
	conn, err := a.acquire(ctx)
	if err != nil {
		writerError(w, unavailable(), "")
		return
	}
	defer conn.Release()
	_, err = conn.Exec(ctx, "SELECT upload_id,sha256,row_count,byte_count,committed_at FROM stream_writer.uploads LIMIT 0")
	if err == nil {
		_, err = conn.Exec(ctx, "SELECT upload_id,row_number,data FROM stream_writer.rows LIMIT 0")
	}
	if err != nil {
		writerError(w, unavailable(), "")
		return
	}
	jsonResponse(w, 200, map[string]string{"status": "ok"})
}

type deadlineReader struct {
	body       io.Reader
	controller *http.ResponseController
	ctx        context.Context
	timeout    time.Duration
}

func (r deadlineReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	deadline := time.Now().Add(r.timeout)
	if end, ok := r.ctx.Deadline(); ok && end.Before(deadline) {
		deadline = end
	}
	_ = r.controller.SetReadDeadline(deadline)
	return r.body.Read(p)
}

func (a *application) upload(w http.ResponseWriter, r *http.Request) {
	id, name, ok := uploadID(w, r)
	if !ok {
		return
	}
	media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || !strings.EqualFold(media, "application/x-ndjson") || (params["charset"] != "" && !strings.EqualFold(params["charset"], "utf-8")) {
		detail(w, 415, "Content-Type must be application/x-ndjson; charset=utf-8")
		return
	}
	if value := r.Header.Get("Content-Encoding"); value != "" && !strings.EqualFold(value, "identity") {
		detail(w, 415, "Content-Encoding is not supported")
		return
	}
	if value := r.Header.Get("Content-Length"); value != "" {
		n, e := strconv.ParseInt(value, 10, 64)
		if e != nil || n < 0 {
			detail(w, 400, "Invalid Content-Length")
			return
		}
		if n > a.s.MaxUploadBytes {
			detail(w, 413, "Upload exceeds configured byte limit")
			return
		}
	}
	if r.ContentLength > a.s.MaxUploadBytes {
		detail(w, 413, "Upload exceeds configured byte limit")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), a.s.UploadTimeout)
	defer cancel()
	control := http.NewResponseController(w)
	defer func() { _ = control.SetReadDeadline(time.Time{}) }()
	body := deadlineReader{body: r.Body, controller: control, ctx: ctx, timeout: a.s.ReadTimeout}
	result, err := a.write(ctx, id, body)
	if err != nil {
		writerError(w, err, name)
		return
	}
	status := 201
	if result.Reused {
		status = 200
	}
	jsonResponse(w, status, result)
}

func (a *application) lookup(w http.ResponseWriter, r *http.Request) {
	id, name, ok := uploadID(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), a.s.CommandTimeout)
	defer cancel()
	conn, err := a.acquire(ctx)
	if err != nil {
		writerError(w, unavailable(), name)
		return
	}
	defer conn.Release()
	result, err := readReceipt(conn.QueryRow(ctx, receiptSQL, id))
	if errors.Is(err, pgx.ErrNoRows) {
		detail(w, 404, "Committed upload not found")
		return
	}
	if err != nil {
		writerError(w, unavailable(), name)
		return
	}
	jsonResponse(w, 200, result)
}

func parsePosition(r *http.Request) (limit, offset int64, after *int64, err error) {
	q := r.URL.Query()
	limit = 100
	read := func(key string, def, min, max int64) int64 {
		if !q.Has(key) {
			return def
		}
		v, e := strconv.ParseInt(q.Get(key), 10, 64)
		if e != nil || v < min || v > max {
			err = fmt.Errorf("invalid query parameter")
		}
		return v
	}
	limit = read("limit", 100, 1, 1000)
	offset = read("offset", 0, 0, 1<<63-1)
	if q.Has("after_row_number") {
		value := read("after_row_number", 0, 0, 1<<63-1)
		after = &value
	}
	if q.Has("offset") && after != nil {
		err = fmt.Errorf("Use either offset or after_row_number")
	}
	return
}

func (a *application) page(w http.ResponseWriter, r *http.Request) {
	id, name, ok := uploadID(w, r)
	if !ok {
		return
	}
	limit, offset, after, err := parsePosition(r)
	if err != nil {
		detail(w, 422, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), a.s.CommandTimeout)
	defer cancel()
	conn, tx, total, err := a.committedRead(ctx, id)
	if err != nil {
		writerError(w, err, name)
		return
	}
	defer conn.Release()
	defer rollback(tx)
	query := "SELECT " + recordSQL + ",row_number FROM stream_writer.rows WHERE upload_id=$1 ORDER BY row_number LIMIT $2 OFFSET $3"
	bounds := []any{id, limit, offset}
	if after != nil {
		query = "SELECT " + recordSQL + ",row_number FROM stream_writer.rows WHERE upload_id=$1 AND row_number>$2 ORDER BY row_number LIMIT $3"
		bounds = []any{id, *after, limit + 1}
	}
	rows, err := tx.Query(ctx, query, bounds...)
	if err != nil {
		writerError(w, unavailable(), name)
		return
	}
	defer rows.Close()
	records := make([][]byte, 0)
	size := 0
	var next any
	var last int64
	for rows.Next() {
		var text string
		var number int64
		if rows.Scan(&text, &number) != nil {
			writerError(w, unavailable(), name)
			return
		}
		if int64(len(records)) == limit {
			next = last
			break
		}
		size += len(text)
		if len(records) > 0 {
			size++
		}
		if size > maxPageBytes {
			writerError(w, &apiError{413, "page_too_large", "Use a smaller limit or stream the result"}, name)
			return
		}
		records = append(records, []byte(text))
		last = number
	}
	if rows.Err() != nil {
		writerError(w, unavailable(), name)
		return
	}
	rows.Close()
	// The page is materialized; slow HTTP clients must not retain a DB snapshot or pool slot.
	rollback(tx)
	conn.Release()
	metadata := map[string]any{"upload_id": name, "row_count": total, "limit": limit}
	if after == nil {
		metadata["offset"] = offset
	} else {
		metadata["after_row_number"] = *after
		metadata["next_after_row_number"] = next
	}
	prefix, _ := json.Marshal(metadata)
	prefix = append(prefix[:len(prefix)-1], []byte(",\"rows\":[")...)
	if len(prefix)+size+2 > maxPageBytes {
		writerError(w, &apiError{413, "page_too_large", "Use a smaller limit or stream the result"}, name)
		return
	}
	body := make([]byte, 0, len(prefix)+size+2)
	body = append(body, prefix...)
	body = append(body, bytes.Join(records, []byte(","))...)
	body = append(body, ']', '}')
	control := http.NewResponseController(w)
	deadline := time.Now().Add(a.s.ReadTimeout)
	if end, ok := ctx.Deadline(); ok && end.Before(deadline) {
		deadline = end
	}
	_ = control.SetWriteDeadline(deadline)
	defer func() { _ = control.SetWriteDeadline(time.Time{}) }()
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	if _, err := w.Write(body); err == nil {
		_ = control.Flush()
	}
}

func (a *application) stream(w http.ResponseWriter, r *http.Request) {
	id, name, ok := uploadID(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), a.s.ExportTimeout)
	defer cancel()
	conn, tx, total, err := a.committedRead(ctx, id)
	if err != nil {
		writerError(w, err, name)
		return
	}
	defer conn.Release()
	defer rollback(tx)
	if err = a.exec(ctx, tx, "DECLARE result_rows NO SCROLL CURSOR FOR SELECT "+recordSQL+" FROM stream_writer.rows WHERE upload_id=$1 ORDER BY row_number", id); err != nil {
		writerError(w, unavailable(), name)
		return
	}
	buffer := make([]byte, 0, chunkBytes)
	started := false
	var sent int64
	control := http.NewResponseController(w)
	flush := func() error {
		if len(buffer) == 0 {
			return nil
		}
		if !started {
			w.Header().Set("Content-Type", "application/x-ndjson")
			w.Header().Set("Cache-Control", "no-store")
			w.Header().Set("X-Row-Count", strconv.FormatInt(total, 10))
			started = true
		}
		deadline := time.Now().Add(a.s.ReadTimeout)
		if end, ok := ctx.Deadline(); ok && end.Before(deadline) {
			deadline = end
		}
		_ = control.SetWriteDeadline(deadline)
		if _, err := w.Write(buffer); err != nil {
			return err
		}
		buffer = buffer[:0]
		return control.Flush()
	}
	defer func() { _ = control.SetWriteDeadline(time.Time{}) }()
	abort := func(err error) {
		if !started {
			writerError(w, err, name)
		} else {
			panic(http.ErrAbortHandler)
		}
	}
	for {
		command, cancel := context.WithTimeout(ctx, a.s.CommandTimeout)
		rows, err := tx.Query(command, fmt.Sprintf("FETCH FORWARD %d FROM result_rows", a.s.Prefetch))
		if err != nil {
			cancel()
			abort(unavailable())
			return
		}
		batch := 0
		for rows.Next() {
			var record string
			if rows.Scan(&record) != nil {
				rows.Close()
				cancel()
				abort(unavailable())
				return
			}
			batch++
			sent++
			line := []byte(record + "\n")
			for len(line) > 0 {
				space := chunkBytes - len(buffer)
				n := min(space, len(line))
				buffer = append(buffer, line[:n]...)
				line = line[n:]
				if len(buffer) == chunkBytes {
					if flush() != nil {
						rows.Close()
						cancel()
						return
					}
				}
			}
		}
		err = rows.Err()
		rows.Close()
		cancel()
		if err != nil {
			abort(unavailable())
			return
		}
		if batch == 0 {
			break
		}
	}
	if sent != total {
		abort(unavailable())
		return
	}
	if err = flush(); err != nil {
		return
	}
	if !started {
		w.Header().Set("Content-Type", "application/x-ndjson")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Row-Count", strconv.FormatInt(total, 10))
		w.WriteHeader(200)
	}
}
