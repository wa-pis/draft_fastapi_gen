package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

var _ pgx.CopyFromSource = (*ndjsonSource)(nil)

func TestNDJSONPreservesRawNumbersAndDigest(t *testing.T) {
	input := "{\"big\":90071992547409931234567890,\"decimal\":1.000000000000000000000000001}\r\n{\"unicode\":\"Привет 🌏\"}"
	id := pgtype.UUID{Bytes: [16]byte{1, 2, 3}, Valid: true}
	source := newNDJSONSource(context.Background(), &oneByteReader{source: strings.NewReader(input)}, id, 1024, 4096)
	var lines []string
	for source.Next() {
		values, err := source.Values()
		if err != nil {
			t.Fatal(err)
		}
		if values[0] != id || values[1] != int64(len(lines)+1) {
			t.Fatalf("wrong COPY identity: %#v", values)
		}
		lines = append(lines, values[2].(string))
	}
	if source.Err() != nil {
		t.Fatal(source.Err())
	}
	want := strings.Split(input, "\r\n")
	if fmt.Sprint(lines) != fmt.Sprint(want) {
		t.Fatalf("original JSON was changed: %#v", lines)
	}
	if source.Rows != 2 || source.Bytes != int64(len(input)) || source.Digest() != fmt.Sprintf("%x", sha256.Sum256([]byte(input))) {
		t.Fatalf("incorrect receipt: rows=%d bytes=%d digest=%s", source.Rows, source.Bytes, source.Digest())
	}
}

func TestNDJSONRejectsUnsupportedJSON(t *testing.T) {
	cases := map[string]string{
		"empty":                           "",
		"blank":                           "\n",
		"blank after object":              "{}\n\n",
		"root array":                      "[]\n",
		"root scalar":                     "null\n",
		"nonfinite":                       "{\"v\":NaN}\n",
		"duplicate":                       "{\"a\":1,\"a\":2}\n",
		"nested duplicate":                "{\"a\":[{\"b\":1,\"b\":2}]}\n",
		"escaped duplicate":               "{\"a\":1,\"\\u0061\":2}\n",
		"escaped supplementary duplicate": "{\"🌏\":1,\"\\ud83c\\udf0f\":2}\n",
		"nul string":                      "{\"v\":\"\\u0000\"}\n",
		"nul key":                         "{\"\\u0000\":0}\n",
		"high surrogate":                  "{\"v\":\"\\ud800\"}\n",
		"low surrogate":                   "{\"v\":\"\\udfff\"}\n",
		"unpaired high":                   "{\"v\":\"\\ud800x\"}\n",
		"two high surrogates":             "{\"v\":\"\\ud800\\ud800\"}\n",
		"surrogate key":                   "{\"\\ud800\":1}\n",
		"malformed":                       "{} trailing\n",
		"multiple objects":                "{} {}\n",
		"invalid UTF8":                    "{\"v\":\"\xff\"}\n",
		"encoded UTF8 surrogate":          "{\"v\":\"\xed\xa0\x80\"}\n",
		"incomplete final line":           "{}\n{\"v\":",
	}
	for name, input := range cases {
		t.Run(name, func(t *testing.T) {
			source := newNDJSONSource(context.Background(), strings.NewReader(input), pgtype.UUID{}, 4096, 8192)
			for source.Next() {
			}
			var failure *apiError
			if !errors.As(source.Err(), &failure) || failure.Status != 400 || failure.Code != "invalid_stream" {
				t.Fatalf("expected invalid_stream, got %v", source.Err())
			}
			if source.Next() {
				t.Fatal("continued after invalid data")
			}
		})
	}
}

func TestNDJSONAcceptsJSONBStringsAndContainers(t *testing.T) {
	for _, input := range []string{
		"{}\n", "{}", "  {\"a\":{\"a\":[]},\"b\":[1,true,false,null,{}]}\r\n",
		"{\"v\":\"\\ud83c\\udf0f\"}\n", "{\"v\":\"\\\\u0000\"}\n",
		"{\"v\":\"\\\\ud800\"}\n", "{\"v\":\"é🌏\\\\\\\"\\n\"}\n",
		"{\"v\":1e-1234,\"w\":1.2345678901234567890e1234}\n",
		"{\"é\":1,\"é\":2}\n", "{}\r", "{}\r\n{}\n",
	} {
		t.Run(input, func(t *testing.T) {
			source := newNDJSONSource(context.Background(), strings.NewReader(input), pgtype.UUID{}, 4096, 8192)
			for source.Next() {
			}
			if source.Err() != nil || source.Rows < 1 {
				t.Fatalf("rejected JSONB input: %v", source.Err())
			}
		})
	}
}

func TestNDJSONLineAndBodyLimits(t *testing.T) {
	for _, test := range []struct {
		name      string
		input     string
		lineLimit int64
		bodyLimit int64
		code      string
	}{
		{"line exact LF", "{}\n", 2, 3, ""},
		{"line exact CRLF", "{}\r\n", 2, 4, ""},
		{"line exact final", "{}", 2, 2, ""},
		{"line exact CR", "{}\r", 2, 3, ""},
		{"line excess", "{}\n", 1, 4, "line_too_large"},
		{"body excess", "{}\r\n", 2, 3, "upload_too_large"},
		{"spaces count", "{} \n", 2, 4, "line_too_large"},
		{"wide valid", "{\"x\":\"" + strings.Repeat("a", 768*1024) + "\"}\n", 1024 * 1024, 2 * 1024 * 1024, ""},
		{"oversize no LF", "{\"x\":\"" + strings.Repeat("a", 1024*1024), 1024 * 1024, 2 * 1024 * 1024, "line_too_large"},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := newNDJSONSource(context.Background(), strings.NewReader(test.input), pgtype.UUID{}, test.lineLimit, test.bodyLimit)
			for source.Next() {
			}
			if test.code == "" {
				if source.Err() != nil {
					t.Fatal(source.Err())
				}
				return
			}
			var failure *apiError
			if !errors.As(source.Err(), &failure) || failure.Status != 413 || failure.Code != test.code {
				t.Fatalf("expected %s, got %v", test.code, source.Err())
			}
		})
	}
}

func TestNDJSONStopsReadingAfterOversizeRecord(t *testing.T) {
	body := &endlessReader{}
	source := newNDJSONSource(context.Background(), body, pgtype.UUID{}, 1024, 1<<40)
	if source.Next() {
		t.Fatal("accepted endless line")
	}
	var failure *apiError
	if !errors.As(source.Err(), &failure) || failure.Code != "line_too_large" {
		t.Fatalf("unexpected failure: %v", source.Err())
	}
	if body.bytes > 64*1024 || len(source.pending) > 1025 {
		t.Fatalf("buffered past the bounded input limit: read=%d pending=%d", body.bytes, len(source.pending))
	}
}

func TestNDJSONPropagatesReadFailureAndCancellation(t *testing.T) {
	failure := errors.New("stream interrupted")
	source := newNDJSONSource(context.Background(), &failedReader{err: failure}, pgtype.UUID{}, 1024, 4096)
	if source.Next() || !errors.Is(source.Err(), failure) {
		t.Fatalf("read error lost: %v", source.Err())
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	source = newNDJSONSource(ctx, strings.NewReader("{}\n"), pgtype.UUID{}, 1024, 4096)
	if source.Next() || !errors.Is(source.Err(), context.Canceled) || source.Bytes != 0 {
		t.Fatalf("cancellation lost: %v", source.Err())
	}
}

func FuzzJSONObjectValidation(f *testing.F) {
	for _, value := range []string{"{}", "{\"a\":[1,{},true]}", "{\"v\":\"\\ud800\"}", "{\"a\":1,\"a\":2}", "{\"v\":\"é🌏\"}"} {
		f.Add(value)
	}
	f.Fuzz(func(t *testing.T, value string) {
		_ = validJSONObject([]byte(value))
	})
}

type oneByteReader struct{ source io.Reader }

func (r *oneByteReader) Read(p []byte) (int, error) { return r.source.Read(p[:1]) }

type failedReader struct{ err error }

func (r *failedReader) Read([]byte) (int, error) { return 0, r.err }

type endlessReader struct{ bytes int }

func (r *endlessReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 'x'
	}
	r.bytes += len(p)
	return len(p), nil
}
