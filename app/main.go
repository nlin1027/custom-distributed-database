// Command app is a dashboard for watching and poking a live cluster.
//
//	go run ./app
//
// then open http://127.0.0.1:7070.
//
// It runs a whole cluster inside this one process: n kvserver.Servers (the
// same code the kvnode binary runs), talking Raft to each other over real TCP
// on 127.0.0.1. It also serves a web page that shows every node's role, term,
// election timer, log, and map a few times a second. From the page you can
// send requests to any node, and stop and restart nodes. Stopping a node is a
// crash: it goes silent, and everything it had in memory is gone.
//
// The page (static/) is plain HTML, CSS, and JavaScript with no build step,
// built into the binary with go:embed. app/README.md lists things to try.
package main

import (
	"embed"
	"flag"
	"io/fs"
	"log"
	"log/slog"
	"net/http"
	"os"
)

//go:embed static
var static embed.FS

func main() {
	addr := flag.String("addr", "127.0.0.1:7070", "address to serve the dashboard on")
	n := flag.Int("n", 3, "number of nodes in the cluster")
	flag.Parse()

	// Record Raft's election messages for the page, and still print
	// everything to the terminal as usual.
	events := newEventLog(500)
	slog.SetDefault(slog.New(events.handler(slog.NewTextHandler(os.Stderr, nil))))

	c, err := newCluster(*n)
	if err != nil {
		log.Fatal(err)
	}

	page, err := fs.Sub(static, "static")
	if err != nil {
		log.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/", http.FileServerFS(page))
	mux.HandleFunc("GET /api/cluster", c.handleState)
	mux.HandleFunc("POST /api/nodes/{id}/stop", c.handleStop)
	mux.HandleFunc("POST /api/nodes/{id}/start", c.handleStart)
	mux.HandleFunc("/api/nodes/{id}/kv/{key}", c.handleKV) // GET, PUT, DELETE
	mux.HandleFunc("GET /api/events", events.handleList)

	slog.Info("app: dashboard ready", "url", "http://"+*addr, "nodes", *n)
	log.Fatal(http.ListenAndServe(*addr, mux))
}
