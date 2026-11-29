// Package kvserver is the key-value service (layer 3 of the design).
//
// Every request, reads included, takes the same path:
//
//	client calls Get / Put / Delete
//	  1. submit: encode the request as an Op
//	  2. submit: raft.Start(op) appends it to the leader's log, returns (index, term)
//	  3. submit: wait until that index has been applied
//	applyLoop, reading committed entries from applyCh:
//	  4. apply the Op to the map (the only code that ever touches the map)
//	  5. hand the result to the request waiting on that index, but only if the
//	     entry that committed there is the one it submitted (same term)
//
// Request handlers never write the map directly. The log decides the order and
// the apply loop follows it. Every node runs its own apply loop over its own
// copy of the log, and Raft keeps those copies identical, so every node ends
// up with the same map.
package kvserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"

	"github.com/nlin1027/custom-distributed-database/internal/raft"
	"github.com/nlin1027/custom-distributed-database/internal/storage"
)

var (
	// ErrStopped is returned for requests made after (or during) Stop.
	ErrStopped = errors.New("kvserver: server stopped")
	// ErrNotLeader is returned by a node that is not the leader (a follower,
	// or a candidate mid-election). Only the leader accepts requests; stage 4
	// adds a hint telling the client where the leader is.
	ErrNotLeader = errors.New("kvserver: not the leader")
	// ErrLeaderChanged means the request made it into the log of a leader that
	// lost its leadership before the entry committed, and a newer leader
	// committed a different entry at that index. The request definitely did
	// NOT happen, so it is safe to retry (stage 4's client will).
	ErrLeaderChanged = errors.New("kvserver: leader changed; request was not applied")
)

// OpKind is the type of a client request.
type OpKind string

const (
	OpGet    OpKind = "get"
	OpPut    OpKind = "put"
	OpDelete OpKind = "delete"
)

// Op is a client request as it is stored in the log.
//
// Stage 5 adds ClientID and RequestID here, so that a client retrying after a
// timeout is not applied twice.
type Op struct {
	Kind  OpKind `json:"kind"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

// result is what applying one Op produced.
type result struct {
	value string
	found bool
	err   error
}

// waiter is a request waiting for its log entry to be applied.
type waiter struct {
	term int         // the term Start gave its entry
	ch   chan result // buffered, so applyLoop never blocks on it
}

// Config says where this node sits in the cluster. The zero value is a
// single-node cluster with no networking. There is no "leader" setting: the
// nodes elect one among themselves.
type Config struct {
	ID    int      // this node's position in Peers
	Peers []string // Raft address (host:port) of every node, same order on every node
}

// Server is one node of the key-value service.
type Server struct {
	raft     *raft.Raft        // this node's copy of the replicated log
	store    *storage.MemStore // touched only by applyLoop
	listener *raft.Listener    // accepts Raft RPCs from other nodes (nil if single node)
	peers    []*raft.TCPPeer   // connections to the other nodes

	mu          sync.Mutex
	waiting     map[int][]*waiter // log index -> requests waiting for it (almost always one)
	lastApplied int               // highest log index applied to store
	stopped     bool

	done chan struct{} // closed when applyLoop has exited
}

// New starts a node: its Raft instance, its apply loop, and (in a cluster) a
// listener for Raft RPCs on cfg.Peers[cfg.ID].
func New(cfg Config) (*Server, error) {
	size := max(len(cfg.Peers), 1)
	if cfg.ID < 0 || cfg.ID >= size {
		return nil, fmt.Errorf("kvserver: bad config: id %d, %d nodes", cfg.ID, size)
	}

	s := &Server{
		store:   storage.NewMemStore(),
		waiting: make(map[int][]*waiter),
		done:    make(chan struct{}),
	}
	peers := make([]raft.Peer, size)
	for i, addr := range cfg.Peers {
		if i != cfg.ID {
			p := raft.NewTCPPeer(addr)
			peers[i] = p
			s.peers = append(s.peers, p)
		}
	}

	applyCh := make(chan raft.ApplyMsg)
	s.raft = raft.New(cfg.ID, peers, applyCh)
	go s.applyLoop(applyCh)

	if len(cfg.Peers) > 1 {
		ln, err := raft.Listen(cfg.Peers[cfg.ID], s.raft)
		if err != nil {
			s.Stop()
			return nil, err
		}
		s.listener = ln
	}
	return s, nil
}

// Get returns the value for key, and whether it exists.
//
// Reads go through the log just like writes. It costs one log entry per read,
// but it guarantees the read sees every write that finished before it started
// (linearizability). It also stops a node that only THINKS it is leader (an
// old leader cut off from the rest) from answering with old data: its entry
// can never commit. A faster read path comes in stage 5.
func (s *Server) Get(ctx context.Context, key string) (value string, found bool, err error) {
	r, err := s.submit(ctx, Op{Kind: OpGet, Key: key})
	return r.value, r.found, err
}

// Put sets key to value.
func (s *Server) Put(ctx context.Context, key, value string) error {
	_, err := s.submit(ctx, Op{Kind: OpPut, Key: key, Value: value})
	return err
}

// Delete removes key. Deleting a missing key is not an error.
func (s *Server) Delete(ctx context.Context, key string) error {
	_, err := s.submit(ctx, Op{Kind: OpDelete, Key: key})
	return err
}

// Status returns this node's Raft state, for debugging.
func (s *Server) Status() raft.Status {
	return s.raft.Status()
}

// Stop shuts the node down, the way a crash would: it stops answering other
// nodes, stops Raft, and waits for the apply loop to exit. Requests still
// waiting get ErrStopped. Calling Stop more than once is fine.
func (s *Server) Stop() {
	s.mu.Lock()
	alreadyStopped := s.stopped
	s.stopped = true
	s.mu.Unlock()

	if !alreadyStopped {
		if s.listener != nil {
			s.listener.Close()
		}
		s.raft.Stop() // Raft closes applyCh, which ends applyLoop
		for _, p := range s.peers {
			p.Close()
		}
	}
	<-s.done
}

// submit puts op in the log and waits until it has been applied.
func (s *Server) submit(ctx context.Context, op Op) (result, error) {
	cmd, err := json.Marshal(op)
	if err != nil {
		return result{}, err
	}

	// Hold s.mu across Start AND registering the waiter. Otherwise the apply
	// loop could apply this index before anyone is listening for it, and the
	// result would be lost.
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return result{}, ErrStopped
	}
	index, term, isLeader := s.raft.Start(cmd)
	if !isLeader {
		s.mu.Unlock()
		return result{}, ErrNotLeader
	}
	w := &waiter{term: term, ch: make(chan result, 1)}
	// Almost always the only waiter for this index. A second one shows up only
	// if this node lost its leadership, had its log cut back by the new
	// leader, won leadership back, and then handed out the same index again.
	// At most one of them can be the entry that commits there; applyLoop
	// tells them apart by term.
	s.waiting[index] = append(s.waiting[index], w)
	s.mu.Unlock()

	select {
	case r := <-w.ch:
		return r, r.err
	case <-ctx.Done():
		// We give up waiting, but the op is already in the leader's log and may
		// still be committed and applied later. So a Put that timed out may or
		// may not have happened. Stage 5 adds request IDs so a retry is safe.
		s.mu.Lock()
		s.waiting[index] = slices.DeleteFunc(s.waiting[index], func(x *waiter) bool { return x == w })
		if len(s.waiting[index]) == 0 {
			delete(s.waiting, index)
		}
		s.mu.Unlock()
		return result{}, ctx.Err()
	}
}

// applyLoop applies committed log entries to the store, in log order. It runs
// on every node. On followers nobody is waiting on the results; applying is
// what keeps their maps identical to the leader's.
func (s *Server) applyLoop(applyCh <-chan raft.ApplyMsg) {
	defer close(s.done)

	for msg := range applyCh {
		// An empty command is a new leader's no-op entry (raft.becomeLeader).
		// There is nothing to apply, but it still takes up an index.
		noop := len(msg.Command) == 0
		var op Op
		if !noop {
			if err := json.Unmarshal(msg.Command, &op); err != nil {
				// Every node would hit the same bad entry, so skipping it is not
				// safe. Stop loudly instead.
				panic(fmt.Sprintf("kvserver: cannot decode log entry %d: %v", msg.Index, err))
			}
		}

		s.mu.Lock()
		if msg.Index != s.lastApplied+1 {
			panic(fmt.Sprintf("kvserver: got log index %d after %d; entries must be applied in order with no gaps",
				msg.Index, s.lastApplied))
		}
		var r result
		if noop {
			slog.Debug("applied no-op", "index", msg.Index, "term", msg.Term)
		} else {
			r = s.apply(op)
			slog.Debug("applied", "index", msg.Index, "term", msg.Term, "kind", op.Kind, "key", op.Key)
		}
		s.lastApplied = msg.Index

		for _, w := range s.waiting[msg.Index] {
			if w.term == msg.Term {
				// Same index and same term means same entry: only the leader of a
				// term creates entries in it, and it never puts two at one index.
				// So this is the request's own entry, and r is its result.
				w.ch <- r
			} else {
				// A different entry committed at this index. The request's own
				// entry was overwritten after its leader lost power, and it can
				// never commit now: an index holds one committed entry, forever.
				w.ch <- result{err: ErrLeaderChanged}
			}
		}
		delete(s.waiting, msg.Index)
		s.mu.Unlock()
	}

	// applyCh was closed: Raft has stopped. Fail anyone still waiting.
	s.mu.Lock()
	defer s.mu.Unlock()
	for index, ws := range s.waiting {
		for _, w := range ws {
			w.ch <- result{err: ErrStopped}
		}
		delete(s.waiting, index)
	}
}

// apply runs one Op against the store.
//
// It must be deterministic: the same store plus the same Op must give the same
// result on every node. So no clocks, no randomness, and no iterating over a
// map (Go randomizes map order).
func (s *Server) apply(op Op) result {
	switch op.Kind {
	case OpGet:
		value, found := s.store.Get(op.Key)
		return result{value: value, found: found}
	case OpPut:
		s.store.Put(op.Key, op.Value)
		return result{}
	case OpDelete:
		s.store.Delete(op.Key)
		return result{}
	default:
		return result{err: fmt.Errorf("kvserver: unknown op kind %q", op.Kind)}
	}
}
