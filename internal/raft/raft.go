// Package raft keeps the same log on several nodes (layer 2 of the design).
//
// Stage 2: replication with a FIXED leader. Every node starts in term 1, and
// the node named as leader stays leader for the whole run. There are no
// elections yet, so if the leader dies the cluster stops accepting writes.
// Stage 3 adds elections.
//
// The service above (kvserver) uses the same two things it used in stage 1:
//
//	Start(cmd)  the leader appends cmd to its log and returns its index
//	applyCh     committed entries come out here, in index order, on EVERY node
//
// Files:
//
//	raft.go      state, Start, the applier
//	leader.go    leader side: send entries to followers, decide what is committed
//	follower.go  follower side: AppendEntries and the consistency check
//	transport.go how nodes reach each other (TCP)
//
// Field and rule names follow Figure 2 of the Raft paper:
// https://raft.github.io/raft.pdf
package raft

import (
	"errors"
	"sync"
)

// ErrStopped is returned by RPC handlers on a node that has been stopped.
var ErrStopped = errors.New("raft: node stopped")

// Role is what a node is currently doing.
type Role int

const (
	Follower Role = iota
	Leader
	// Candidate arrives in stage 3 with elections.
)

func (r Role) String() string {
	if r == Leader {
		return "leader"
	}
	return "follower"
}

// LogEntry is one slot in the log.
type LogEntry struct {
	Term    int    // the leader's term when the entry was created
	Command []byte // opaque to Raft; the service decides what it means
}

// ApplyMsg is one committed log entry, delivered to the service on applyCh.
type ApplyMsg struct {
	Index   int
	Command []byte
}

// Raft is one node's share of the replicated log.
type Raft struct {
	mu    sync.Mutex
	me    int    // this node's ID: its position in peers
	peers []Peer // peers[i] reaches node i; peers[me] is unused

	// Persistent state (Figure 2). Real Raft writes these to disk before
	// answering any RPC. We keep them in memory until stage 5, so a node that
	// restarts comes back empty and has to be sent the whole log again.
	currentTerm int
	log         []LogEntry // log[0] is a placeholder so real entries start at 1

	// Volatile state on every node.
	role        Role
	leaderID    int // who this node believes is leader (stage 4: client hints)
	commitIndex int // highest index known to be committed
	lastApplied int // highest index sent on applyCh

	// Volatile state on the leader, rebuilt whenever a node becomes leader.
	nextIndex  []int // per node: index of the next entry to send it
	matchIndex []int // per node: highest index known to be stored on it
	triggers   []chan struct{}

	applyCh   chan<- ApplyMsg
	applyCond *sync.Cond // wakes the applier when commitIndex moves or on Stop
	stopCh    chan struct{}
	stopped   bool
	wg        sync.WaitGroup // replicator goroutines
}

// New creates the Raft node with ID me and starts its background goroutines.
//
// peers[i] is how to reach node i (peers[me] is ignored). leader is the node
// that leads for the whole run; stage 2 has no elections, so this comes from
// configuration. A cluster of one node still works: it is its own majority.
//
// Committed entries are sent on applyCh, so the caller must keep reading it.
// applyCh is closed after Stop.
func New(me int, peers []Peer, leader int, applyCh chan<- ApplyMsg) *Raft {
	rf := &Raft{
		me:          me,
		peers:       peers,
		currentTerm: 1, // fixed for now; elections (stage 3) move it forward
		log:         make([]LogEntry, 1),
		role:        Follower,
		leaderID:    leader,
		applyCh:     applyCh,
		stopCh:      make(chan struct{}),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	if me == leader {
		rf.becomeLeader()
	}
	go rf.applier()
	return rf
}

// Start is called on the leader to add a command to the log. It appends the
// command, wakes the replicators, and returns right away with the index the
// command got. It does not wait for the command to be committed: the caller
// watches applyCh for that index.
//
// On a follower it returns isLeader = false and does nothing. term is used in
// stage 3, where a leader change can put a different command at that index.
func (rf *Raft) Start(command []byte) (index, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.stopped || rf.role != Leader {
		return 0, rf.currentTerm, false
	}

	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: command})
	index = rf.lastLogIndex()
	rf.matchIndex[rf.me] = index // the leader trivially has its own entry
	rf.nextIndex[rf.me] = index + 1

	rf.advanceCommitIndex() // commits right away only in a 1-node cluster
	for _, trigger := range rf.triggers {
		if trigger != nil {
			select {
			case trigger <- struct{}{}: // wake that follower's replicator
			default: // already woken; it will send everything new anyway
			}
		}
	}
	return index, rf.currentTerm, true
}

// GetState returns the current term and whether this node is the leader.
func (rf *Raft) GetState() (term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == Leader
}

// Status is a snapshot of a node's Raft state, for debugging and tests.
type Status struct {
	ID           int    `json:"id"`
	Role         string `json:"role"`
	Term         int    `json:"term"`
	Leader       int    `json:"leader"`
	LastLogIndex int    `json:"lastLogIndex"`
	CommitIndex  int    `json:"commitIndex"`
	LastApplied  int    `json:"lastApplied"`
	NextIndex    []int  `json:"nextIndex,omitempty"`  // leader only
	MatchIndex   []int  `json:"matchIndex,omitempty"` // leader only
}

// Status returns a copy of this node's current state.
func (rf *Raft) Status() Status {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return Status{
		ID:           rf.me,
		Role:         rf.role.String(),
		Term:         rf.currentTerm,
		Leader:       rf.leaderID,
		LastLogIndex: rf.lastLogIndex(),
		CommitIndex:  rf.commitIndex,
		LastApplied:  rf.lastApplied,
		NextIndex:    append([]int(nil), rf.nextIndex...),
		MatchIndex:   append([]int(nil), rf.matchIndex...),
	}
}

// Stop shuts the node down: replicators exit, then the applier closes
// applyCh. Calling Stop more than once is fine.
func (rf *Raft) Stop() {
	rf.mu.Lock()
	if rf.stopped {
		rf.mu.Unlock()
		return
	}
	rf.stopped = true
	close(rf.stopCh)
	rf.applyCond.Signal()
	rf.mu.Unlock()

	rf.wg.Wait() // an RPC in flight finishes within its timeout
}

// applier sends committed entries on applyCh, in order, one at a time.
// It is unchanged from stage 1: it only ever looks at commitIndex, so it does
// not care whether an entry was committed by one node or by a majority.
func (rf *Raft) applier() {
	rf.mu.Lock()
	for {
		for !rf.stopped && rf.lastApplied == rf.commitIndex {
			rf.applyCond.Wait()
		}
		if rf.stopped {
			rf.mu.Unlock()
			close(rf.applyCh)
			return
		}

		rf.lastApplied++
		msg := ApplyMsg{Index: rf.lastApplied, Command: rf.log[rf.lastApplied].Command}

		rf.mu.Unlock() // never hold the lock while sending
		rf.applyCh <- msg
		rf.mu.Lock()
	}
}

// Log helpers. Code reads the log through these instead of indexing it
// directly, so that snapshots (a later stage), which cut off the front of the
// log, only have to change these two functions.

func (rf *Raft) lastLogIndex() int { return len(rf.log) - 1 }

func (rf *Raft) termAt(index int) int { return rf.log[index].Term }
