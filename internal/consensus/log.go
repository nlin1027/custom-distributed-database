// Package consensus decides the ORDER of commands (layer 2 of the design).
//
// Today it holds Log: a log for a cluster of one node. With one node there is
// nobody to agree with, so an entry counts as committed the moment it is
// appended. Milestone 2 replaces this with Raft, where an entry is committed
// only once a majority of nodes has stored it.
//
// The interface is kept the same as Raft's on purpose:
//
//	Start(cmd)  appends cmd to the log and returns its index, without waiting
//	applyCh     committed entries come out here, in index order, exactly once
//
// The service above (kvserver) only uses those two things, so swapping this
// Log for Raft should not change how kvserver works.
package consensus

import "sync"

// ApplyMsg is one committed log entry, delivered to the service on applyCh.
type ApplyMsg struct {
	Index   int    // position in the log; the first real entry is 1
	Command []byte // opaque to this package; the service decides what it means
}

// entry is one slot in the log. Raft will add a Term field here.
type entry struct {
	Command []byte
}

// Log is a replicated log for a cluster of one node.
type Log struct {
	mu   sync.Mutex
	cond *sync.Cond // wakes the applier when commitIndex moves or Stop is called

	// entries[0] is an unused placeholder so the first real entry has index 1,
	// matching the Raft paper. The entry with index i lives at entries[i].
	entries []entry

	// commitIndex is the highest index that is committed (safe to apply).
	// lastApplied is the highest index already sent on applyCh.
	// Invariant: lastApplied <= commitIndex <= len(entries)-1.
	//
	// With one node, commitIndex jumps to the end of the log on every Start.
	// With Raft, it only moves once a majority has stored the entry, so
	// lastApplied can lag behind for a while. That is why they are separate.
	commitIndex int
	lastApplied int

	applyCh chan<- ApplyMsg
	stopped bool
}

// NewLog creates an empty log and starts its applier goroutine.
// Committed entries are sent on applyCh, so the caller must keep reading it.
// applyCh is closed after Stop.
func NewLog(applyCh chan<- ApplyMsg) *Log {
	l := &Log{
		entries: make([]entry, 1), // the placeholder at index 0
		applyCh: applyCh,
	}
	l.cond = sync.NewCond(&l.mu)
	go l.applier()
	return l
}

// Start appends command to the log and returns the index it was given. It
// does not wait for the command to be applied: the caller watches applyCh for
// that index.
//
// isLeader is always true while the log is running. It is in the signature
// because in Raft only the leader may accept new commands; a follower returns
// false and the client has to retry elsewhere.
func (l *Log) Start(command []byte) (index int, isLeader bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped {
		return 0, false
	}

	l.entries = append(l.entries, entry{Command: command})
	index = len(l.entries) - 1

	// A majority of a 1-node cluster is 1 node, so the entry is committed now.
	l.commitIndex = index
	l.cond.Signal()
	return index, true
}

// Stop shuts the log down. The applier exits and closes applyCh. Committed
// entries that were not yet sent on applyCh are dropped.
func (l *Log) Stop() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.stopped = true
	l.cond.Signal()
}

// applier is the goroutine that sends committed entries to applyCh, in order.
//
// It is separate from Start for two reasons. Start never blocks on a slow
// consumer. And because only this one goroutine sends, entries can never come
// out of order, even when many clients call Start at the same time.
func (l *Log) applier() {
	l.mu.Lock()
	for {
		for !l.stopped && l.lastApplied == l.commitIndex {
			l.cond.Wait() // releases mu while sleeping, re-takes it on wake-up
		}
		if l.stopped {
			l.mu.Unlock()
			close(l.applyCh)
			return
		}

		l.lastApplied++
		msg := ApplyMsg{Index: l.lastApplied, Command: l.entries[l.lastApplied].Command}

		// Never hold the lock while sending: the consumer may be slow, and
		// Start must still be able to append in the meantime.
		l.mu.Unlock()
		l.applyCh <- msg
		l.mu.Lock()
	}
}
