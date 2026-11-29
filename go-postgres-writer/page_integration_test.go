package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type pageWrite struct {
	body     []byte
	deadline time.Time
	started  time.Time
}

// This client stops consuming the response until the socket deadline expires.
type slowPageWriter struct {
	header   http.Header
	mu       sync.Mutex
	deadline time.Time
	writes   chan pageWrite
	release  chan struct{}
}

func (w *slowPageWriter) Header() http.Header { return w.header }
func (w *slowPageWriter) WriteHeader(int)     {}
func (w *slowPageWriter) SetWriteDeadline(deadline time.Time) error {
	w.mu.Lock()
	w.deadline = deadline
	w.mu.Unlock()
	return nil
}
func (w *slowPageWriter) Write(body []byte) (int, error) {
	w.mu.Lock()
	deadline := w.deadline
	w.mu.Unlock()
	w.writes <- pageWrite{append([]byte(nil), body...), deadline, time.Now()}
	var timeout <-chan time.Time
	if !deadline.IsZero() {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		timeout = timer.C
	}
	select {
	case <-timeout:
		return 0, os.ErrDeadlineExceeded
	case <-w.release:
		return 0, io.ErrClosedPipe
	}
}

func TestPageReleasesDatabaseBeforeSlowResponse(t *testing.T) {
	database := os.Getenv("WRITER_TEST_DATABASE_URL")
	if database == "" {
		t.Skip("set WRITER_TEST_DATABASE_URL to a PostgreSQL database with schema.sql applied")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cfg, err := pgxpool.ParseConfig(database)
	if err != nil {
		t.Fatal("invalid test database URL")
	}
	cfg.MaxConns, cfg.MinConns = 1, 0
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal("test database is unavailable")
	}
	defer pool.Close()
	app := &application{s: settings{
		APIToken: strings.Repeat("x", 32), PoolSize: 1,
		CommandTimeout: 5 * time.Second, AcquireTimeout: time.Second,
		UploadTimeout: 5 * time.Second, MaxLineBytes: 1024, MaxUploadBytes: 1024,
	}, pool: pool}
	var id pgtype.UUID
	id.Valid = true
	if _, err = rand.Read(id.Bytes[:]); err != nil {
		t.Fatal(err)
	}
	id.Bytes[6], id.Bytes[8] = (id.Bytes[6]&15)|64, (id.Bytes[8]&63)|128
	receipt, err := app.write(ctx, id, strings.NewReader("{\"value\":1}\n"))
	if err != nil {
		t.Fatalf("create test upload: %v", err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if _, err := pool.Exec(cleanup, "DELETE FROM stream_writer.rows WHERE upload_id=$1", id); err != nil {
			t.Error("delete test rows:", err)
		}
		if _, err := pool.Exec(cleanup, "DELETE FROM stream_writer.uploads WHERE upload_id=$1", id); err != nil {
			t.Error("delete test receipt:", err)
		}
	}()
	for _, tc := range []struct {
		name                string
		readTimeout, parent time.Duration
	}{
		{"read_timeout", 200 * time.Millisecond, 2 * time.Second},
		{"request_deadline", 2 * time.Second, 200 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app.s.ReadTimeout = tc.readTimeout
			requestCtx, stop := context.WithTimeout(ctx, tc.parent)
			defer stop()
			request := httptest.NewRequest(http.MethodGet, "/v1/uploads/"+receipt.UploadID+"/rows?limit=1", nil).WithContext(requestCtx)
			request.Header.Set("Authorization", "Bearer "+app.s.APIToken)
			writer := &slowPageWriter{header: make(http.Header), writes: make(chan pageWrite, 1), release: make(chan struct{})}
			done := make(chan struct{})
			go func() {
				defer close(done)
				selectedHandler(app).ServeHTTP(writer, request)
			}()
			defer func() {
				close(writer.release)
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("page handler did not stop")
				}
			}()
			select {
			case write := <-writer.writes:
				var page struct {
					Rows []json.RawMessage `json:"rows"`
				}
				if json.Unmarshal(write.body, &page) != nil || len(page.Rows) != 1 {
					t.Fatalf("unexpected page: %s", write.body)
				}
				if acquired := pool.Stat().AcquiredConns(); acquired != 0 {
					t.Fatalf("slow page client retains %d database connections", acquired)
				}
				if write.deadline.IsZero() || write.deadline.After(write.started.Add(tc.readTimeout)) {
					t.Fatal("page write lacks the read timeout bound")
				}
				end, _ := requestCtx.Deadline()
				if write.deadline.After(end) {
					t.Fatal("page write exceeds the request deadline")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("page was not written")
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("slow page handler did not respect its write deadline")
			}
			writer.mu.Lock()
			defer writer.mu.Unlock()
			if !writer.deadline.IsZero() {
				t.Fatal("page write deadline was not reset")
			}
		})
	}
}
