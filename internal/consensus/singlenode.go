// Package consensus decides the ORDER of commands (layer 2 of the design).
//
// Today it holds SingleNode: a log on one machine. With one node there is
// nobody to agree with, so an entry counts as committed the moment it is
// appended. Milestone 2 replaces this with Raft, where an entry is committed
// only once a majority of nodes has stored it.
//
// The interface is kept the same as Raft's on purpose:
//
//	Start(cmd)  appends cmd to the log and returns its index, without waiting
//	applyCh     committed entries come out here, in index order, exactly once
//
// The service above (kvserver) only uses those two things, so swapping
// SingleNode for Raft should not change how kvserver works.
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

// SingleNode is a replicated log with a cluster of one.
type SingleNode struct {
	mu   sync.Mutex
	cond *sync.Cond // wakes the applier when commitIndex moves or Stop is called

	// log[0] is an unused placeholder so the first real entry has index 1,
	// matching the Raft paper. The entry with index i lives at log[i].
	log []entry

	// commitIndex is the highest index that is committed (safe to apply).
	// lastApplied is the highest index already sent on applyCh.
	// Invariant: lastApplied <= commitIndex <= len(log)-1.
	//
	// With one node, commitIndex jumps to the end of the log on every Start.
	// With Raft, it only moves once a majority has stored the entry, so
	// lastApplied can lag behind for a while. That is why they are separate.
	commitIndex int
	lastApplied int

	applyCh chan<- ApplyMsg
	stopped bool
}

// NewSingleNode creates an empty log and starts its applier goroutine.
// Committed entries are sent on applyCh, so the caller must keep reading it.
// applyCh is closed after Stop.
func NewSingleNode(applyCh chan<- ApplyMsg) *SingleNode {
	n := &SingleNode{
		log:     make([]entry, 1), // the placeholder at index 0
		applyCh: applyCh,
	}
	n.cond = sync.NewCond(&n.mu)
	go n.applier()
	return n
}

// Start appends command to the log and returns the index it was given. It
// does not wait for the command to be applied: the caller watches applyCh for
// that index.
//
// isLeader is always true for a running single node. It is in the signature
// because in Raft only the leader may accept new commands; a follower returns
// false and the client has to retry elsewhere.
func (n *SingleNode) Start(command []byte) (index int, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return 0, false
	}

	n.log = append(n.log, entry{Command: command})
	index = len(n.log) - 1

	// A majority of a 1-node cluster is 1 node, so the entry is committed now.
	n.commitIndex = index
	n.cond.Signal()
	return index, true
}

// Stop shuts the log down. The applier exits and closes applyCh. Committed
// entries that were not yet sent on applyCh are dropped.
func (n *SingleNode) Stop() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.stopped = true
	n.cond.Signal()
}

// applier is the goroutine that sends committed entries to applyCh, in order.
//
// It is separate from Start for two reasons. Start never blocks on a slow
// consumer. And because only this one goroutine sends, entries can never come
// out of order, even when many clients call Start at the same time.
func (n *SingleNode) applier() {
	n.mu.Lock()
	for {
		for !n.stopped && n.lastApplied == n.commitIndex {
			n.cond.Wait() // releases mu while sleeping, re-takes it on wake-up
		}
		if n.stopped {
			n.mu.Unlock()
			close(n.applyCh)
			return
		}

		n.lastApplied++
		msg := ApplyMsg{Index: n.lastApplied, Command: n.log[n.lastApplied].Command}

		// Never hold the lock while sending: the consumer may be slow, and
		// Start must still be able to append in the meantime.
		n.mu.Unlock()
		n.applyCh <- msg
		n.mu.Lock()
	}
}
