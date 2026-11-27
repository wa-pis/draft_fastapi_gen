package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"hash"
	"io"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgtype"
)

// ndjsonSource retains at most one record and the fixed-size input buffer.
type ndjsonSource struct {
	ctx            context.Context
	body           io.Reader
	reader         *bufio.Reader
	uploadID       pgtype.UUID
	maxLineBytes   int64
	maxUploadBytes int64
	digest         hash.Hash
	pending        []byte
	current        string
	err            error
	eof            bool
	Rows           int64
	Bytes          int64
}

func newNDJSONSource(ctx context.Context, body io.Reader, uploadID pgtype.UUID, maxLineBytes, maxUploadBytes int64) *ndjsonSource {
	s := &ndjsonSource{
		ctx: ctx, body: body, uploadID: uploadID,
		maxLineBytes: maxLineBytes, maxUploadBytes: maxUploadBytes,
		digest: sha256.New(),
	}
	s.reader = bufio.NewReaderSize(s, 64*1024)
	return s
}

// Read counts and hashes the original request, before CRLF normalization.
func (s *ndjsonSource) Read(p []byte) (int, error) {
	if err := s.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := s.body.Read(p)
	s.Bytes += int64(n)
	if s.Bytes > s.maxUploadBytes {
		return 0, &apiError{Status: 413, Code: "upload_too_large", Message: "Upload exceeds the byte limit"}
	}
	if n > 0 {
		_, _ = s.digest.Write(p[:n])
	}
	return n, err
}

func (s *ndjsonSource) Next() bool {
	if s.err != nil || s.eof {
		return false
	}
	s.current = ""
	s.pending = s.pending[:0]
	for {
		if err := s.ctx.Err(); err != nil {
			s.err = err
			return false
		}
		fragment, err := s.reader.ReadSlice('\n')
		complete := len(fragment) > 0 && fragment[len(fragment)-1] == '\n'
		if complete {
			fragment = fragment[:len(fragment)-1]
		}
		if int64(len(s.pending))+int64(len(fragment)) > s.maxLineBytes+1 {
			s.err = &apiError{Status: 413, Code: "line_too_large", Message: "A record exceeds the byte limit"}
			return false
		}
		s.pending = append(s.pending, fragment...)
		if err != nil && err != bufio.ErrBufferFull && err != io.EOF {
			s.err = err
			return false
		}
		if err == io.EOF {
			s.eof = true
			if len(s.pending) == 0 {
				if s.Rows == 0 {
					s.err = &apiError{Status: 400, Code: "invalid_stream", Message: "Upload must contain at least one JSON object"}
				}
				return false
			}
		}
		if !complete && !s.eof {
			continue
		}
		line := s.pending
		if len(line) > 0 && line[len(line)-1] == '\r' {
			line = line[:len(line)-1]
		}
		if int64(len(line)) > s.maxLineBytes {
			s.err = &apiError{Status: 413, Code: "line_too_large", Message: "A record exceeds the byte limit"}
			return false
		}
		if !validJSONObject(line) {
			s.err = &apiError{Status: 400, Code: "invalid_stream", Message: "Each line must be a valid JSON object"}
			return false
		}
		s.Rows++
		s.current = string(line)
		return true
	}
}

func (s *ndjsonSource) Values() ([]any, error) {
	return []any{s.uploadID, s.Rows, s.current}, s.err
}

func (s *ndjsonSource) Err() error     { return s.err }
func (s *ndjsonSource) Digest() string { return hex.EncodeToString(s.digest.Sum(nil)) }

func validJSONObject(line []byte) bool {
	if !utf8.Valid(line) || !json.Valid(line) {
		return false
	}
	v := jsonValidator{data: line}
	v.space()
	if v.pos == len(line) || line[v.pos] != '{' || !v.value(0) {
		return false
	}
	v.space()
	return v.pos == len(line)
}

// json.Valid checks grammar; this walk enforces the stricter JSONB input contract
// without decoding large payload strings or converting arbitrary-precision numbers.
type jsonValidator struct {
	data []byte
	pos  int
}

func (v *jsonValidator) space() {
	for v.pos < len(v.data) {
		switch v.data[v.pos] {
		case ' ', '\t', '\r', '\n':
			v.pos++
		default:
			return
		}
	}
}

func (v *jsonValidator) value(depth int) bool {
	if depth >= 1000 {
		return false
	}
	v.space()
	switch v.data[v.pos] {
	case '{':
		v.pos++
		v.space()
		if v.data[v.pos] == '}' {
			v.pos++
			return true
		}
		keys := make(map[string]struct{})
		for {
			start := v.pos
			if !v.string() {
				return false
			}
			var key string
			if err := json.Unmarshal(v.data[start:v.pos], &key); err != nil {
				return false
			}
			if _, duplicate := keys[key]; duplicate {
				return false
			}
			keys[key] = struct{}{}
			v.space()
			v.pos++ // colon; syntax was checked by json.Valid
			if !v.value(depth + 1) {
				return false
			}
			v.space()
			if v.data[v.pos] == '}' {
				v.pos++
				return true
			}
			v.pos++ // comma
			v.space()
		}
	case '[':
		v.pos++
		v.space()
		if v.data[v.pos] == ']' {
			v.pos++
			return true
		}
		for {
			if !v.value(depth + 1) {
				return false
			}
			v.space()
			if v.data[v.pos] == ']' {
				v.pos++
				return true
			}
			v.pos++ // comma
		}
	case '"':
		return v.string()
	default:
		for v.pos < len(v.data) {
			switch v.data[v.pos] {
			case ',', '}', ']', ' ', '\t', '\r', '\n':
				return true
			default:
				v.pos++
			}
		}
		return true
	}
}

func (v *jsonValidator) string() bool {
	v.pos++ // opening quote
	for v.pos < len(v.data) {
		switch v.data[v.pos] {
		case '"':
			v.pos++
			return true
		case '\\':
			v.pos++
			if v.data[v.pos] != 'u' {
				v.pos++
				continue
			}
			code := hex4(v.data[v.pos+1 : v.pos+5])
			v.pos += 5
			if code == 0 || code >= 0xdc00 && code <= 0xdfff {
				return false
			}
			if code >= 0xd800 && code <= 0xdbff {
				if v.pos+6 > len(v.data) || v.data[v.pos] != '\\' || v.data[v.pos+1] != 'u' {
					return false
				}
				low := hex4(v.data[v.pos+2 : v.pos+6])
				if low < 0xdc00 || low > 0xdfff {
					return false
				}
				v.pos += 6
			}
		default:
			v.pos++
		}
	}
	return false
}

func hex4(digits []byte) uint16 {
	var value uint16
	for _, ch := range digits {
		value <<= 4
		switch {
		case ch >= '0' && ch <= '9':
			value |= uint16(ch - '0')
		case ch >= 'a' && ch <= 'f':
			value |= uint16(ch-'a') + 10
		default:
			value |= uint16(ch-'A') + 10
		}
	}
	return value
}
