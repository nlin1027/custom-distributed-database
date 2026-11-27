// Package kvserver is the key-value service (layer 3 of the design).
//
// Every request, reads included, takes the same path:
//
//	client calls Get / Put / Delete
//	  1. submit: encode the request as an Op
//	  2. submit: log.Start(op) appends it to the log and returns its index
//	  3. submit: wait until that index has been applied
//	applyLoop, reading committed entries from applyCh:
//	  4. apply the Op to the map (the only code that ever touches the map)
//	  5. hand the result to the request waiting on that index
//
// Request handlers never write the map directly. The log decides the order and
// the apply loop follows it. That rule is what lets us replace the single-node
// log with Raft later: every replica runs the same apply loop over the same
// log, so every replica ends up with the same map.
package kvserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/nlin1027/custom-distributed-database/internal/consensus"
	"github.com/nlin1027/custom-distributed-database/internal/storage"
)

var (
	// ErrStopped is returned for requests made after (or during) Stop.
	ErrStopped = errors.New("kvserver: server stopped")
	// ErrNotLeader is returned when the log refuses a command. It cannot
	// happen with a single node; with Raft it tells the client to go to the
	// leader instead.
	ErrNotLeader = errors.New("kvserver: not the leader")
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
// Milestone 3 adds ClientID and RequestID here, so that a client retrying
// after a timeout is not applied twice.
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

// Server is a single-node key-value server.
type Server struct {
	log   *consensus.Log    // decides the order of every request
	store *storage.MemStore // touched only by applyLoop

	mu          sync.Mutex
	waiting     map[int]chan result // log index -> the request waiting for it
	lastApplied int                 // highest log index applied to store
	stopped     bool

	done chan struct{} // closed when applyLoop has exited
}

// New creates a server and starts its apply loop.
func New() *Server {
	applyCh := make(chan consensus.ApplyMsg)
	s := &Server{
		log:     consensus.NewLog(applyCh),
		store:   storage.NewMemStore(),
		waiting: make(map[int]chan result),
		done:    make(chan struct{}),
	}
	go s.applyLoop(applyCh)
	return s
}

// Get returns the value for key, and whether it exists.
//
// Reads go through the log just like writes. It costs one log entry per read,
// but it guarantees the read sees every write that finished before it started
// (linearizability). With Raft this stops a stale leader from serving old
// data. A faster read path (ReadIndex or leases) can come later.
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

// Stop shuts the server down and waits for the apply loop to exit. Requests
// still waiting get ErrStopped. Calling Stop more than once is fine.
func (s *Server) Stop() {
	s.mu.Lock()
	alreadyStopped := s.stopped
	s.stopped = true
	s.mu.Unlock()

	if !alreadyStopped {
		s.log.Stop() // the log closes applyCh, which ends applyLoop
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
	index, isLeader := s.log.Start(cmd)
	if !isLeader {
		s.mu.Unlock()
		return result{}, ErrNotLeader
	}
	ch := make(chan result, 1) // buffered, so applyLoop never blocks on us
	s.waiting[index] = ch
	s.mu.Unlock()

	select {
	case r := <-ch:
		return r, r.err
	case <-ctx.Done():
		// We give up waiting, but the op is already in the log and WILL still
		// be applied. So a Put that timed out may or may not have happened.
		// That is why milestone 3 adds request IDs: a retry must be safe.
		s.mu.Lock()
		delete(s.waiting, index)
		s.mu.Unlock()
		return result{}, ctx.Err()
	}
}

// applyLoop applies committed log entries to the store, in log order.
func (s *Server) applyLoop(applyCh <-chan consensus.ApplyMsg) {
	defer close(s.done)

	for msg := range applyCh {
		var op Op
		if err := json.Unmarshal(msg.Command, &op); err != nil {
			// Every replica would hit the same bad entry, so skipping it is not
			// safe. Stop loudly instead.
			panic(fmt.Sprintf("kvserver: cannot decode log entry %d: %v", msg.Index, err))
		}

		s.mu.Lock()
		if msg.Index != s.lastApplied+1 {
			panic(fmt.Sprintf("kvserver: got log index %d after %d; entries must be applied in order with no gaps",
				msg.Index, s.lastApplied))
		}
		r := s.apply(op)
		s.lastApplied = msg.Index
		slog.Debug("applied", "index", msg.Index, "kind", op.Kind, "key", op.Key)

		if ch, ok := s.waiting[msg.Index]; ok {
			ch <- r
			delete(s.waiting, msg.Index)
		}
		s.mu.Unlock()
	}

	// applyCh was closed: the log has stopped. Fail anyone still waiting.
	s.mu.Lock()
	defer s.mu.Unlock()
	for index, ch := range s.waiting {
		ch <- result{err: ErrStopped}
		delete(s.waiting, index)
	}
}

// apply runs one Op against the store.
//
// It must be deterministic: the same store plus the same Op must give the same
// result on every replica. So no clocks, no randomness, and no iterating over
// a map (Go randomizes map order).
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
