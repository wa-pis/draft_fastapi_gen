package main

import (
	"errors"
	"math"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type settings struct {
	DatabaseURL    string
	APIToken       string
	PoolSize       int32
	Prefetch       int
	MaxUploadBytes int64
	MaxLineBytes   int64
	UploadTimeout  time.Duration
	ExportTimeout  time.Duration
	ReadTimeout    time.Duration
	AcquireTimeout time.Duration
	CommandTimeout time.Duration
}

func loadSettings() (settings, error) {
	s := settings{DatabaseURL: os.Getenv("WRITER_DATABASE_URL"), APIToken: os.Getenv("WRITER_API_TOKEN")}
	invalid := errors.New("invalid WRITER_ configuration; check required values and limits")
	u, err := url.Parse(s.DatabaseURL)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Host == "" {
		return s, invalid
	}
	if len(s.APIToken) < 32 {
		return s, invalid
	}
	for _, b := range []byte(s.APIToken) {
		if b > 127 || b <= 32 || b == 127 {
			return s, invalid
		}
	}
	integer := func(key string, def, min, max int64) int64 {
		v := def
		if raw, ok := os.LookupEnv("WRITER_" + key); ok {
			n, e := strconv.ParseInt(raw, 10, 64)
			if e != nil {
				err = invalid
				return def
			}
			v = n
		}
		if v < min || v > max {
			err = invalid
		}
		return v
	}
	s.PoolSize = int32(integer("POOL_SIZE", 4, 1, 32))
	s.Prefetch = int(integer("EXPORT_PREFETCH_ROWS", 8, 1, 32))
	s.MaxUploadBytes = integer("MAX_UPLOAD_BYTES", 5*1024*1024*1024, 1, math.MaxInt64)
	s.MaxLineBytes = integer("MAX_LINE_BYTES", 1024*1024, 1, math.MaxInt32-1)
	duration := func(key string, def float64) time.Duration {
		v := def
		if raw, ok := os.LookupEnv("WRITER_" + key); ok {
			n, e := strconv.ParseFloat(raw, 64)
			if e != nil {
				err = invalid
				return time.Second
			}
			v = n
		}
		if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 || v > float64(math.MaxInt64)/float64(time.Second) {
			err = invalid
			return time.Second
		}
		return time.Duration(v * float64(time.Second))
	}
	s.UploadTimeout = duration("UPLOAD_TIMEOUT_SECONDS", 3600)
	s.ExportTimeout = duration("EXPORT_TIMEOUT_SECONDS", 3600)
	s.ReadTimeout = duration("READ_TIMEOUT_SECONDS", 30)
	s.AcquireTimeout = duration("ACQUIRE_TIMEOUT_SECONDS", 5)
	s.CommandTimeout = duration("DB_COMMAND_TIMEOUT_SECONDS", 60)
	for _, key := range []string{"EXPORT_PREFETCH_ADAPTIVE", "EXPORT_PREFETCH_HARD_LIMIT"} {
		if value := strings.ToLower(os.Getenv("WRITER_" + key)); value != "" && value != "false" && value != "0" {
			return s, errors.New("Go exports use fixed prefetch; adaptive and hard-limit modes are unsupported")
		}
	}
	if err != nil {
		return s, invalid
	}
	return s, nil
}
