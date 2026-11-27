package raft

import "time"

// heartbeatInterval is how often the leader contacts each follower even when
// there is nothing new to send.
const heartbeatInterval = 50 * time.Millisecond

// becomeLeader sets up the leader-only state and starts one replicator per
// follower. Caller holds rf.mu (or is New, before anything else runs).
// Stage 2 calls it once at startup; stage 3 calls it after winning an election.
func (rf *Raft) becomeLeader() {
	rf.role = Leader
	rf.leaderID = rf.me
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))
	rf.triggers = make([]chan struct{}, len(rf.peers))

	for peer := range rf.peers {
		// Optimistic guess: assume every follower is fully up to date. If it is
		// not, the consistency check fails and nextIndex walks backwards.
		rf.nextIndex[peer] = rf.lastLogIndex() + 1
		if peer == rf.me {
			rf.matchIndex[peer] = rf.lastLogIndex()
			continue
		}
		trigger := make(chan struct{}, 1)
		rf.triggers[peer] = trigger
		rf.wg.Add(1)
		go rf.replicator(peer, trigger)
	}
}

// replicator keeps one follower's log in sync with the leader's. Each
// follower gets its own replicator goroutine, so a slow or dead follower never
// holds up the others.
//
// It wakes up when Start adds an entry (trigger), and every heartbeatInterval
// even if nothing is new. Those empty AppendEntries are heartbeats: they carry
// the leader's commitIndex to followers, and they let a follower that was down
// catch up without waiting for the next write. In stage 3 they also tell
// followers the leader is alive, which stops them from starting an election.
func (rf *Raft) replicator(peer int, trigger <-chan struct{}) {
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
		rf.syncFollower(peer)
	}
}

// syncFollower sends AppendEntries to peer until the peer has every entry the
// leader has. If an RPC fails (the peer is down or unreachable), it gives up
// until the next heartbeat.
func (rf *Raft) syncFollower(peer int) {
	for {
		rf.mu.Lock()
		if rf.stopped || rf.role != Leader {
			rf.mu.Unlock()
			return
		}
		next := rf.nextIndex[peer]
		args := &AppendEntriesArgs{
			Term:         rf.currentTerm,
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
			return // try again on the next heartbeat
		}

		rf.mu.Lock()
		// Things may have changed while we were waiting for the reply.
		if rf.stopped || rf.role != Leader || rf.currentTerm != args.Term {
			rf.mu.Unlock()
			return
		}
		if reply.Term > rf.currentTerm {
			// Cannot happen while the term is fixed. In stage 3 it means a newer
			// leader exists, so this node must step down to follower.
			rf.mu.Unlock()
			return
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
				return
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

// advanceCommitIndex moves commitIndex to the highest entry that a majority
// of nodes (the leader included) has stored, and wakes the applier.
// Caller holds rf.mu.
func (rf *Raft) advanceCommitIndex() {
	for n := rf.lastLogIndex(); n > rf.commitIndex; n-- {
		// A leader only counts replicas for entries from its OWN term; older
		// entries get committed along with them (Raft paper, section 5.4.2).
		// With a fixed term every entry is from term 1, so this never skips
		// anything yet. It starts to matter when leaders change (stage 3).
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
