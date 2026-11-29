// Command kvnode runs one node of the key-value store.
//
// Each node has two addresses: an HTTP address for clients (-addr) and a Raft
// address for the other nodes (its entry in -peers). Real systems split them
// the same way; etcd, for example, uses port 2379 for clients and 2380 for
// peers.
//
// One node on its own (it is its own majority):
//
//	go run ./cmd/kvnode -v
//
// A 3-node cluster, one command per terminal. The nodes elect a leader among
// themselves within about half a second. Stop the leader with Ctrl+C and the
// other two elect a new one.
//
//	go run ./cmd/kvnode -id 0 -addr 127.0.0.1:8000 -peers 127.0.0.1:9000,127.0.0.1:9001,127.0.0.1:9002 -v
//	go run ./cmd/kvnode -id 1 -addr 127.0.0.1:8001 -peers 127.0.0.1:9000,127.0.0.1:9001,127.0.0.1:9002 -v
//	go run ./cmd/kvnode -id 2 -addr 127.0.0.1:8002 -peers 127.0.0.1:9000,127.0.0.1:9001,127.0.0.1:9002 -v
//
// GET /status on any node shows its role, term, and who it thinks the leader is.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/nlin1027/custom-distributed-database/internal/kvserver"
)

func main() {
	addr := flag.String("addr", "localhost:8080", "HTTP address for clients")
	id := flag.Int("id", 0, "this node's position in -peers")
	peers := flag.String("peers", "", "comma-separated Raft addresses of ALL nodes, same order on every node (empty = single node)")
	verbose := flag.Bool("v", false, "log every log entry as it is applied (elections are always logged)")
	flag.Parse()

	if *verbose {
		slog.SetLogLoggerLevel(slog.LevelDebug)
	}

	cfg := kvserver.Config{ID: *id}
	if *peers != "" {
		cfg.Peers = strings.Split(*peers, ",")
	}
	kv, err := kvserver.New(cfg)
	if err != nil {
		slog.Error("could not start node", "err", err)
		os.Exit(1)
	}
	status := kv.Status()
	slog.Info("node started", "id", status.ID, "role", status.Role, "nodes", max(len(cfg.Peers), 1))

	httpServer := &http.Server{Addr: *addr, Handler: kvserver.NewHandler(kv)}
	serveErr := make(chan error, 1)
	go func() { serveErr <- httpServer.ListenAndServe() }()
	slog.Info("serving clients", "addr", *addr)

	// Run until Ctrl+C, or until the HTTP server fails to start.
	interrupt, stopListening := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stopListening()
	select {
	case err := <-serveErr:
		slog.Error("http server failed", "err", err)
		kv.Stop()
		os.Exit(1)
	case <-interrupt.Done():
	}

	// Shut down in order: stop taking requests, let in-flight ones finish,
	// then stop the node.
	slog.Info("shutting down")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("http shutdown", "err", err)
	}
	kv.Stop()
}
