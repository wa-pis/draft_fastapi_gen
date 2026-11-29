package main

import (
	"context"
	"embed"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql openapi.json
var assets embed.FS

func run() error {
	if len(os.Args) < 2 {
		return fmt.Errorf("usage: go-postgres-writer init-db | serve [--host 0.0.0.0] [--port 8080]")
	}
	if os.Args[1] == "--help" || os.Args[1] == "-h" {
		fmt.Println("usage: go-postgres-writer init-db | serve [--host 0.0.0.0] [--port 8080]")
		return nil
	}
	mode := os.Args[1]
	if mode != "init-db" && mode != "serve" {
		return fmt.Errorf("unknown command; use init-db or serve")
	}
	flags := flag.NewFlagSet(mode, flag.ContinueOnError)
	host := flags.String("host", "0.0.0.0", "HTTP bind address")
	port := flags.Int("port", 8080, "HTTP port")
	if err := flags.Parse(os.Args[2:]); err != nil {
		if err == flag.ErrHelp {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || *port < 1 || *port > 65535 {
		return fmt.Errorf("invalid command arguments")
	}
	s, err := loadSettings()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if mode == "init-db" {
		connctx, cancel := context.WithTimeout(ctx, s.AcquireTimeout)
		defer cancel()
		conn, err := pgx.Connect(connctx, s.DatabaseURL)
		if err != nil {
			return fmt.Errorf("database initialization failed; check connection and schema privileges")
		}
		defer conn.Close(context.Background())
		txctx, end := context.WithTimeout(ctx, s.CommandTimeout)
		defer end()
		tx, err := conn.Begin(txctx)
		if err != nil {
			return fmt.Errorf("database initialization failed")
		}
		defer rollback(tx)
		text, _ := assets.ReadFile("schema.sql")
		if _, err = tx.Exec(txctx, string(text)); err == nil {
			err = tx.Commit(txctx)
		}
		if err != nil {
			return fmt.Errorf("database initialization failed; check connection and schema privileges")
		}
		fmt.Println("Database schema initialized")
		return nil
	}
	cfg, err := pgxpool.ParseConfig(s.DatabaseURL)
	if err != nil {
		return fmt.Errorf("database connection unavailable")
	}
	cfg.MaxConns, cfg.MinConns = s.PoolSize, 1
	cfg.ConnConfig.ConnectTimeout = s.AcquireTimeout
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return fmt.Errorf("database connection unavailable")
	}
	defer pool.Close()
	server := &http.Server{
		Addr: net.JoinHostPort(*host, fmt.Sprint(*port)), Handler: selectedHandler(&application{s: s, pool: pool}),
		ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 65 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if server.Shutdown(shutdown) != nil {
			_ = server.Close()
		}
	}()
	log.Printf("HTTP listening on %s", server.Addr)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("HTTP server failed")
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
