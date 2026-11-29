// Package raft keeps the same log on several nodes (layer 2 of the design).
//
// Stage 3: leader election. There is no fixed leader any more. Every node
// starts as a follower. A follower that hears nothing from a leader for a
// randomized election timeout becomes a candidate, moves to a new term, and
// asks the others for their votes. Votes from a majority make it the leader of
// that term, and its heartbeats stop everyone else from starting elections.
// When the leader dies its heartbeats stop, some follower's timer runs out,
// and the cluster elects a new leader on its own.
//
// The service above (kvserver) still uses the same two things:
//
//	Start(cmd)  the leader appends cmd to its log; returns its index and term
//	applyCh     committed entries come out here, in index order, on EVERY node
//
// Files:
//
//	raft.go      state, New, Start, the applier
//	election.go  election timer, RequestVote, switching roles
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
	"time"
)

// ErrStopped is returned by RPC handlers on a node that has been stopped.
var ErrStopped = errors.New("raft: node stopped")

// Role is what a node is currently doing. The ways it can change (Figure 4 of
// the paper):
//
//	Follower  -> Candidate  its election timer runs out
//	Candidate -> Candidate  the timer runs out again (split vote): new term, new election
//	Candidate -> Leader     it gets votes from a majority
//	Candidate -> Follower   it hears from the leader of its term, or sees a newer term
//	Leader    -> Follower   it sees a newer term
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Leader:
		return "leader"
	case Candidate:
		return "candidate"
	default:
		return "follower"
	}
}

// LogEntry is one slot in the log.
type LogEntry struct {
	Term    int    // the leader's term when the entry was created
	Command []byte // opaque to Raft; empty for the no-op a new leader appends
}

// ApplyMsg is one committed log entry, delivered to the service on applyCh.
type ApplyMsg struct {
	Index int
	// Term is the term the entry was created in. An index and a term together
	// name exactly one entry, so the service compares this with the term Start
	// returned to find out whether the entry that committed at Index is the
	// one it submitted. After a leader change it may not be.
	Term int
	// Command is empty for a new leader's no-op entry (see becomeLeader). The
	// service has nothing to apply for it, but the index still counts.
	Command []byte
}

// Raft is one node's share of the replicated log.
type Raft struct {
	mu    sync.Mutex
	me    int    // this node's ID: its position in peers
	peers []Peer // peers[i] reaches node i; peers[me] is unused

	// Persistent state (Figure 2). Real Raft writes these to disk before
	// answering any RPC. We keep them in memory until stage 5, so a node that
	// restarts comes back with an empty log, term 0, and no memory of whom it
	// voted for. That is unsafe: it can vote a second time in a term it already
	// voted in, which can give that term two leaders.
	currentTerm int
	votedFor    int        // who this node voted for in currentTerm; -1 = nobody yet
	log         []LogEntry // log[0] is a placeholder so real entries start at 1

	// Volatile state on every node.
	role             Role
	leaderID         int       // who this node thinks leads currentTerm; -1 = unknown (stage 4: client hints)
	commitIndex      int       // highest index known to be committed
	lastApplied      int       // highest index sent on applyCh
	electionDeadline time.Time // if no leader is heard from by then, start an election

	// Volatile state on the leader, rebuilt every time a node becomes leader
	// and dropped when it steps down.
	nextIndex  []int // per node: index of the next entry to send it
	matchIndex []int // per node: highest index known to be stored on it
	triggers   []chan struct{}

	applyCh   chan<- ApplyMsg
	applyCond *sync.Cond // wakes the applier when commitIndex moves or on Stop
	stopCh    chan struct{}
	stopped   bool
	wg        sync.WaitGroup // election timer, replicators, vote requests
}

// New creates the Raft node with ID me and starts its background goroutines.
//
// peers[i] is how to reach node i (peers[me] is ignored). Every node starts as
// a follower in term 0 with an empty log. Nobody is leader until the first
// election timer runs out, somewhere between electionTimeoutMin and
// electionTimeoutMax after start. A cluster of one node elects itself at once.
//
// Committed entries are sent on applyCh, so the caller must keep reading it.
// applyCh is closed after Stop.
func New(me int, peers []Peer, applyCh chan<- ApplyMsg) *Raft {
	rf := newRaft(me, peers, applyCh)
	rf.start()
	return rf
}

// newRaft builds a node without starting any goroutines. Unit tests use it
// directly so they can call the RPC handlers by hand with no timers going off.
func newRaft(me int, peers []Peer, applyCh chan<- ApplyMsg) *Raft {
	rf := &Raft{
		me:       me,
		peers:    peers,
		votedFor: -1,
		log:      make([]LogEntry, 1),
		role:     Follower,
		leaderID: -1,
		applyCh:  applyCh,
		stopCh:   make(chan struct{}),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.resetElectionTimer()
	return rf
}

// start launches the election timer and the applier.
func (rf *Raft) start() {
	rf.mu.Lock()
	if len(rf.peers) == 1 {
		// A cluster of one is its own majority and nobody else can ever lead,
		// so there is no point waiting out a timeout first.
		rf.startElection()
	}
	rf.wg.Add(1)
	rf.mu.Unlock()

	go rf.electionTicker()
	go rf.applier()
}

// Start is called on the leader to add a command to the log. It appends the
// command, wakes the replicators, and returns right away with the index and
// term the entry got. It does not wait for the command to be committed: the
// caller watches applyCh for that index.
//
// The term matters since stage 3. If this node loses its leadership before the
// entry commits, a new leader can put a different entry at the same index. The
// caller spots that by comparing term with ApplyMsg.Term.
//
// On a node that is not the leader it returns isLeader = false and does
// nothing. command must not be empty: an empty command marks a no-op entry.
func (rf *Raft) Start(command []byte) (index, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.stopped || rf.role != Leader {
		return 0, rf.currentTerm, false
	}
	return rf.appendEntry(command), rf.currentTerm, true
}

// GetState returns the current term and whether this node thinks it is the
// leader. A leader that has been cut off from the others still thinks so: it
// only finds out it was replaced when it hears about a newer term.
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
	VotedFor     int    `json:"votedFor"` // -1 = nobody in this term
	Leader       int    `json:"leader"`   // -1 = unknown
	LastLogIndex int    `json:"lastLogIndex"`
	CommitIndex  int    `json:"commitIndex"`
	LastApplied  int    `json:"lastApplied"`
	NextIndex    []int  `json:"nextIndex,omitempty"`  // leader only
	MatchIndex   []int  `json:"matchIndex,omitempty"` // leader only
	// ElectionTimerMs is how long until this node starts an election if it
	// hears nothing from a leader before then. Heartbeats keep pushing it back.
	// Always 0 on a leader, which has no election timer running.
	ElectionTimerMs int `json:"electionTimerMs"`
}

// Status returns a copy of this node's current state.
func (rf *Raft) Status() Status {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	timer := 0
	if rf.role != Leader {
		timer = max(0, int(time.Until(rf.electionDeadline).Milliseconds()))
	}
	return Status{
		ID:              rf.me,
		Role:            rf.role.String(),
		Term:            rf.currentTerm,
		VotedFor:        rf.votedFor,
		Leader:          rf.leaderID,
		LastLogIndex:    rf.lastLogIndex(),
		CommitIndex:     rf.commitIndex,
		LastApplied:     rf.lastApplied,
		NextIndex:       append([]int(nil), rf.nextIndex...),
		MatchIndex:      append([]int(nil), rf.matchIndex...),
		ElectionTimerMs: timer,
	}
}

// Log returns a copy of this node's log, for debugging and the dashboard in
// app/. Element i is the entry at index i+1. It includes entries that are not
// committed yet: compare with Status().CommitIndex.
func (rf *Raft) Log() []LogEntry {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return append([]LogEntry(nil), rf.log[1:]...)
}

// Stop shuts the node down: the election timer, replicators, and vote
// requests exit, then the applier closes applyCh. Calling Stop more than once
// is fine.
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
// It only ever looks at commitIndex, so it does not care who committed an
// entry or how: one node, a majority, this leader or an earlier one.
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
		entry := rf.log[rf.lastApplied]
		msg := ApplyMsg{Index: rf.lastApplied, Term: entry.Term, Command: entry.Command}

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
