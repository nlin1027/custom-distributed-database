package raft

import (
	"log/slog"
	"time"
)

// heartbeatInterval is how often the leader contacts each follower even when
// there is nothing new to send. It must be well below electionTimeoutMin, or
// followers would start elections against a perfectly healthy leader.
const heartbeatInterval = 50 * time.Millisecond

// becomeLeader is called when this node wins an election. It sets up the
// leader-only state, starts one replicator per follower, and appends a no-op
// entry. Caller holds rf.mu.
func (rf *Raft) becomeLeader() {
	slog.Info("raft: won election", "node", rf.me, "term", rf.currentTerm)
	rf.role = Leader
	rf.leaderID = rf.me
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))
	rf.triggers = make([]chan struct{}, len(rf.peers))

	for peer := range rf.peers {
		// Optimistic guess: assume every follower has our whole log. If one
		// does not, the consistency check fails and nextIndex walks back.
		rf.nextIndex[peer] = rf.lastLogIndex() + 1
		if peer == rf.me {
			continue // matchIndex[me] is set by appendEntry below
		}
		trigger := make(chan struct{}, 1)
		rf.triggers[peer] = trigger
		rf.wg.Add(1)
		go rf.replicator(peer, rf.currentTerm, trigger)
	}

	// Start the term with a no-op entry (Raft paper, section 8). Two reasons:
	//
	//  1. Committing it commits everything before it. A leader only counts
	//     replicas of entries from its OWN term (see advanceCommitIndex), so
	//     entries left over from earlier terms would otherwise stay
	//     uncommitted until the next client write, which may never come.
	//  2. Sending it is the new leader's first heartbeat, so the other nodes
	//     hear about the new leader right away, before their timers run out.
	//
	// (Stage 5's fast reads need it too: until a leader has committed an entry
	// from its own term, it cannot be sure how far the commit index really is.)
	rf.appendEntry(nil)
}

// appendEntry adds an entry from the current term to the leader's own log and
// wakes every replicator to send it. It returns the entry's index. Caller
// holds rf.mu and is the leader.
func (rf *Raft) appendEntry(command []byte) int {
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: command})
	index := rf.lastLogIndex()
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
	return index
}

// replicator keeps one follower's log in sync with the leader's, for one term.
// Each follower gets its own replicator goroutine, so a slow or dead follower
// never holds up the others. Once this node is no longer the leader of that
// term, the replicator exits. Winning a later election starts new ones.
//
// It wakes up when appendEntry adds an entry (trigger), and every
// heartbeatInterval even if nothing is new. Those empty AppendEntries are
// heartbeats. They carry the leader's commitIndex, they let a follower that
// was down catch up without waiting for the next write, and (since stage 3)
// they reset the follower's election timer: as long as they keep arriving,
// nobody starts an election.
func (rf *Raft) replicator(peer, term int, trigger <-chan struct{}) {
	defer rf.wg.Done()
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-rf.stopCh:
			return
		case <-trigger:
		case <-ticker.C:
		}
		if !rf.syncFollower(peer, term) {
			return
		}
	}
}

// syncFollower sends AppendEntries to peer until the peer has every entry the
// leader has. If an RPC fails (the peer is down or unreachable), it gives up
// until the next heartbeat. It returns false once this node is no longer the
// leader of term.
func (rf *Raft) syncFollower(peer, term int) (stillLeader bool) {
	for {
		rf.mu.Lock()
		if !rf.isLeaderOf(term) {
			rf.mu.Unlock()
			return false
		}
		next := rf.nextIndex[peer]
		args := &AppendEntriesArgs{
			Term:         term,
			LeaderID:     rf.me,
			PrevLogIndex: next - 1,
			PrevLogTerm:  rf.termAt(next - 1),
			// Everything from next onwards. Copied, because the log must not be
			// shared outside the lock.
			Entries:      append([]LogEntry(nil), rf.log[next:]...),
			LeaderCommit: rf.commitIndex,
		}
		rf.mu.Unlock()

		// Never hold the lock during an RPC: it can take up to rpcTimeout.
		reply, err := rf.peers[peer].AppendEntries(args)
		if err != nil {
			return true // try again on the next heartbeat
		}

		rf.mu.Lock()
		if reply.Term > rf.currentTerm {
			// The follower has seen a newer term. So there may be a newer
			// leader, and it certainly isn't us: step down.
			rf.becomeFollower(reply.Term)
			rf.mu.Unlock()
			return false
		}
		// Things may have changed while we were waiting for the reply.
		if !rf.isLeaderOf(term) {
			rf.mu.Unlock()
			return false
		}

		if reply.Success {
			// The follower's log now matches ours up to the last entry we sent.
			match := args.PrevLogIndex + len(args.Entries)
			rf.matchIndex[peer] = max(rf.matchIndex[peer], match)
			rf.nextIndex[peer] = match + 1
			rf.advanceCommitIndex()
			caughtUp := rf.nextIndex[peer] > rf.lastLogIndex()
			rf.mu.Unlock()
			if caughtUp {
				return true
			}
			continue // entries were added while the RPC was in flight
		}

		// The consistency check failed: the follower does not have our entry at
		// PrevLogIndex. Step back one entry and try again. Eventually we reach a
		// point where both logs agree (index 0 always agrees), and the follower
		// takes everything from there.
		if rf.nextIndex[peer] > 1 {
			rf.nextIndex[peer]--
		}
		rf.mu.Unlock()
	}
}

// isLeaderOf reports whether this node is still running and still the leader
// of term. Caller holds rf.mu.
func (rf *Raft) isLeaderOf(term int) bool {
	return !rf.stopped && rf.role == Leader && rf.currentTerm == term
}

// advanceCommitIndex moves commitIndex to the highest entry that a majority
// of nodes (the leader included) has stored, and wakes the applier.
// Caller holds rf.mu and is the leader.
func (rf *Raft) advanceCommitIndex() {
	for n := rf.lastLogIndex(); n > rf.commitIndex; n-- {
		// A leader only counts replicas of entries from its OWN term. Older
		// entries get committed along with them (Raft paper, section 5.4.2).
		// Figure 8 of the paper shows why: an entry from an older term can be
		// on a majority and still be overwritten later by another leader, so
		// "on a majority" alone does not make it safe. Since terms only grow
		// along the log, once we reach an older term everything below it is
		// older too, so we can stop. becomeLeader's no-op is what gets those
		// older entries committed promptly.
		if rf.termAt(n) != rf.currentTerm {
			return
		}

		stored := 0
		for peer := range rf.peers {
			if rf.matchIndex[peer] >= n {
				stored++
			}
		}
		if stored > len(rf.peers)/2 {
			rf.commitIndex = n // everything up to n is committed
			rf.applyCond.Signal()
			return
		}
	}
}
