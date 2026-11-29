package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/nlin1027/custom-distributed-database/internal/kvserver"
)

// requestTimeout is how long a client request from the page may wait for its
// entry to commit. Without a majority it never will, so the request times out.
const requestTimeout = 3 * time.Second

// cluster is n nodes running in this process. Each has a fixed Raft address,
// so a restarted node comes back where the others expect it.
type cluster struct {
	configs   []kvserver.Config
	startedAt time.Time // lets an open page notice that the app was restarted

	lifecycle sync.Mutex // one stop or start at a time; held while Stop runs

	mu    sync.Mutex // guards nodes; only held briefly, so polling never waits on a Stop
	nodes []*kvserver.Server
}

func newCluster(n int) (*cluster, error) {
	if n < 1 {
		return nil, fmt.Errorf("need at least 1 node, got %d", n)
	}
	addrs, err := freeAddrs(n)
	if err != nil {
		return nil, err
	}
	c := &cluster{startedAt: time.Now(), nodes: make([]*kvserver.Server, n)}
	for i := range n {
		c.configs = append(c.configs, kvserver.Config{ID: i, Peers: addrs})
	}
	for i := range n {
		if _, err := c.start(i); err != nil {
			return nil, err
		}
	}
	return c, nil
}

// freeAddrs finds n TCP ports on 127.0.0.1 that are free right now.
func freeAddrs(n int) ([]string, error) {
	var addrs []string
	for range n {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		addrs = append(addrs, ln.Addr().String())
		ln.Close()
	}
	return addrs, nil
}

// node returns node i, or nil while it is stopped.
func (c *cluster) node(i int) *kvserver.Server {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[i]
}

// start starts node i if it is stopped, and reports whether it did. Like a
// real restart before stage 5 (no persistence), the node comes back with an
// empty log and map, in term 0.
func (c *cluster) start(i int) (started bool, err error) {
	c.lifecycle.Lock()
	defer c.lifecycle.Unlock()
	if c.node(i) != nil {
		return false, nil // already running
	}
	s, err := kvserver.New(c.configs[i])
	if err != nil {
		return false, fmt.Errorf("start node %d: %w", i, err)
	}
	c.mu.Lock()
	c.nodes[i] = s
	c.mu.Unlock()
	return true, nil
}

// stop crashes node i if it is running, and reports whether it did. The node
// stops answering everyone, and everything it had in memory is lost.
func (c *cluster) stop(i int) (stopped bool) {
	c.lifecycle.Lock()
	defer c.lifecycle.Unlock()
	c.mu.Lock()
	s := c.nodes[i]
	c.nodes[i] = nil // from now on the page sees it as stopped
	c.mu.Unlock()
	if s == nil {
		return false // already stopped
	}
	s.Stop() // can take a few hundred ms: it waits for RPCs in flight
	return true
}

// nodeState is one node as the page sees it.
type nodeState struct {
	ID       int                 `json:"id"`
	RaftAddr string              `json:"raftAddr"`
	Up       bool                `json:"up"`
	Info     *kvserver.DebugInfo `json:"info,omitempty"` // nil while stopped
}

// handleState returns every node's state. The page polls it.
func (c *cluster) handleState(w http.ResponseWriter, r *http.Request) {
	var nodes []nodeState
	for i, cfg := range c.configs {
		st := nodeState{ID: i, RaftAddr: cfg.Peers[i]}
		if s := c.node(i); s != nil {
			info := s.Debug()
			st.Up, st.Info = true, &info
		}
		nodes = append(nodes, st)
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"startedAt": c.startedAt, "nodes": nodes})
}

func (c *cluster) handleStop(w http.ResponseWriter, r *http.Request) {
	i, ok := c.nodeID(w, r)
	if !ok {
		return
	}
	if c.stop(i) {
		slog.Info("app: stopped node", "node", i)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (c *cluster) handleStart(w http.ResponseWriter, r *http.Request) {
	i, ok := c.nodeID(w, r)
	if !ok {
		return
	}
	started, err := c.start(i)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if started {
		slog.Info("app: started node", "node", i)
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleKV passes /api/nodes/{id}/kv/{key} to node id's real HTTP handler as
// /kv/{key}. So the page sees exactly what a client of a kvnode would: the
// same status codes and error messages.
func (c *cluster) handleKV(w http.ResponseWriter, r *http.Request) {
	i, ok := c.nodeID(w, r)
	if !ok {
		return
	}
	s := c.node(i)
	if s == nil {
		http.Error(w, fmt.Sprintf("node %d is stopped", i), http.StatusBadGateway)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	key := r.PathValue("key")
	inner := r.Clone(ctx)
	inner.URL.Path = "/kv/" + key
	inner.URL.RawPath = "/kv/" + url.PathEscape(key) // keeps a "/" inside the key in one path segment
	kvserver.NewHandler(s).ServeHTTP(w, inner)
}

// nodeID reads {id} from the path. If it is not a node, it answers 404 and
// returns false.
func (c *cluster) nodeID(w http.ResponseWriter, r *http.Request) (int, bool) {
	i, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || i < 0 || i >= len(c.configs) {
		http.Error(w, "no such node", http.StatusNotFound)
		return 0, false
	}
	return i, true
}
