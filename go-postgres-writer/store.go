package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type apiError struct {
	Status  int
	Code    string
	Message string
}

func (e *apiError) Error() string { return e.Message }

type receipt struct {
	UploadID    string    `json:"upload_id"`
	SHA256      string    `json:"sha256"`
	RowCount    int64     `json:"row_count"`
	ByteCount   int64     `json:"byte_count"`
	CommittedAt time.Time `json:"committed_at"`
	Reused      bool      `json:"reused"`
}

const receiptSQL = "SELECT upload_id::text, sha256, row_count, byte_count, committed_at FROM stream_writer.uploads WHERE upload_id=$1"
const recordSQL = "jsonb_build_object('row_number', row_number, 'data', data)::text"

func readReceipt(row pgx.Row) (receipt, error) {
	var r receipt
	err := row.Scan(&r.UploadID, &r.SHA256, &r.RowCount, &r.ByteCount, &r.CommittedAt)
	return r, err
}

func rollback(tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = tx.Rollback(ctx)
}

func (a *application) exec(ctx context.Context, tx pgx.Tx, query string, args ...any) error {
	command, cancel := context.WithTimeout(ctx, a.s.CommandTimeout)
	defer cancel()
	_, err := tx.Exec(command, query, args...)
	return err
}

func (a *application) transactionReceipt(ctx context.Context, tx pgx.Tx, id pgtype.UUID) (receipt, error) {
	command, cancel := context.WithTimeout(ctx, a.s.CommandTimeout)
	defer cancel()
	return readReceipt(tx.QueryRow(command, receiptSQL, id))
}

func (a *application) acquire(ctx context.Context) (*pgxpool.Conn, error) {
	acquire, cancel := context.WithTimeout(ctx, a.s.AcquireTimeout)
	defer cancel()
	return a.pool.Acquire(acquire)
}

func unavailable() *apiError {
	return &apiError{503, "database_unavailable", "Database is unavailable; retry the same ID"}
}
func commitUnknown() *apiError {
	return &apiError{503, "commit_unknown", "Commit response is unavailable; GET the receipt or retry the same upload ID"}
}

func writeError(ctx context.Context, err error) error {
	var api *apiError
	if errors.As(err, &api) {
		return api
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return &apiError{408, "upload_timeout", "Upload time limit exceeded"}
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return &apiError{408, "stream_timeout", "Timed out waiting for stream data"}
	}
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.Canceled) {
		return &apiError{400, "client_disconnected", "Upload interrupted by client"}
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && strings.HasPrefix(pgErr.Code, "22") {
		return &apiError{400, "invalid_stream", "A value is unsupported by JSONB"}
	}
	return unavailable()
}

func (a *application) write(ctx context.Context, id pgtype.UUID, body io.Reader) (receipt, error) {
	var empty receipt
	conn, err := a.acquire(ctx)
	if err != nil {
		return empty, unavailable()
	}
	defer conn.Release()
	command, cancel := context.WithTimeout(ctx, a.s.CommandTimeout)
	tx, err := conn.Begin(command)
	cancel()
	if err != nil {
		return empty, unavailable()
	}
	defer rollback(tx)
	if err = a.exec(ctx, tx, "SET LOCAL synchronous_commit = on"); err != nil {
		return empty, unavailable()
	}
	hash := sha256.Sum256(id.Bytes[:])
	key := int64(binary.BigEndian.Uint64(hash[:8]))
	var locked bool
	command, cancel = context.WithTimeout(ctx, a.s.CommandTimeout)
	err = tx.QueryRow(command, "SELECT pg_try_advisory_xact_lock($1)", key).Scan(&locked)
	cancel()
	if err != nil {
		return empty, unavailable()
	}
	if !locked {
		return empty, &apiError{409, "upload_in_progress", "This upload is in progress"}
	}
	source := newNDJSONSource(ctx, body, id, a.s.MaxLineBytes, a.s.MaxUploadBytes)
	result, err := a.transactionReceipt(ctx, tx, id)
	if err == nil {
		for source.Next() {
		}
		if err = source.Err(); err != nil {
			return empty, writeError(ctx, err)
		}
		if result.SHA256 != source.Digest() || result.RowCount != source.Rows || result.ByteCount != source.Bytes {
			return empty, &apiError{409, "upload_conflict", "Upload ID has other data"}
		}
		result.Reused = true
	} else if errors.Is(err, pgx.ErrNoRows) {
		if err = a.exec(ctx, tx, "INSERT INTO stream_writer.uploads (upload_id,sha256,row_count,byte_count) VALUES ($1,$2,0,0)", id, strings.Repeat("0", 64)); err != nil {
			return empty, unavailable()
		}
		_, err = tx.CopyFrom(ctx, pgx.Identifier{"stream_writer", "rows"}, []string{"upload_id", "row_number", "data"}, source)
		if err != nil {
			if source.Err() != nil {
				err = source.Err()
			}
			return empty, writeError(ctx, err)
		}
		command, cancel = context.WithTimeout(ctx, a.s.CommandTimeout)
		result, err = readReceipt(tx.QueryRow(command,
			"UPDATE stream_writer.uploads SET sha256=$2,row_count=$3,byte_count=$4,committed_at=clock_timestamp() WHERE upload_id=$1 RETURNING upload_id::text,sha256,row_count,byte_count,committed_at",
			id, source.Digest(), source.Rows, source.Bytes))
		cancel()
		if err != nil {
			return empty, writeError(ctx, err)
		}
	} else {
		return empty, unavailable()
	}
	command, cancel = context.WithTimeout(ctx, a.s.CommandTimeout)
	err = tx.Commit(command)
	cancel()
	if err != nil {
		return empty, commitUnknown()
	}
	return result, nil
}

func (a *application) committedRead(ctx context.Context, id pgtype.UUID) (*pgxpool.Conn, pgx.Tx, int64, error) {
	conn, err := a.acquire(ctx)
	if err != nil {
		return nil, nil, 0, unavailable()
	}
	command, cancel := context.WithTimeout(ctx, a.s.CommandTimeout)
	tx, err := conn.BeginTx(command, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	cancel()
	if err != nil {
		conn.Release()
		return nil, nil, 0, unavailable()
	}
	var count int64
	command, cancel = context.WithTimeout(ctx, a.s.CommandTimeout)
	err = tx.QueryRow(command, "SELECT row_count FROM stream_writer.uploads WHERE upload_id=$1", id).Scan(&count)
	cancel()
	if err != nil {
		rollback(tx)
		conn.Release()
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil, 0, &apiError{404, "upload_not_found", "Committed upload not found"}
		}
		return nil, nil, 0, unavailable()
	}
	return conn, tx, count, nil
}
