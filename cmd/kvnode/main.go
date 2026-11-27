// Command kvnode runs a single-node key-value server over HTTP.
//
//	go run ./cmd/kvnode            listen on localhost:8080
//	go run ./cmd/kvnode -v         also log every applied log entry
//	go run ./cmd/kvnode -addr :9000
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/nlin1027/custom-distributed-database/internal/kvserver"
)

func main() {
	addr := flag.String("addr", "localhost:8080", "address to listen on")
	verbose := flag.Bool("v", false, "log every log entry as it is applied")
	flag.Parse()

	if *verbose {
		slog.SetLogLoggerLevel(slog.LevelDebug)
	}

	kv := kvserver.New()
	httpServer := &http.Server{Addr: *addr, Handler: kvserver.NewHandler(kv)}

	serveErr := make(chan error, 1)
	go func() { serveErr <- httpServer.ListenAndServe() }()
	slog.Info("kvnode listening", "addr", *addr)

	// Run until Ctrl+C, or until the HTTP server fails to start.
	interrupt, stopListening := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stopListening()
	select {
	case err := <-serveErr:
		slog.Error("http server failed", "err", err)
		os.Exit(1)
	case <-interrupt.Done():
	}

	// Shut down in order: stop taking requests, let in-flight ones finish,
	// then stop the KV server.
	slog.Info("shutting down")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("http shutdown", "err", err)
	}
	kv.Stop()
}
