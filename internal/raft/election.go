package raft

import (
	"log/slog"
	"math/rand/v2"
	"time"
)

// The election timeout is how long a follower waits without hearing from a
// leader before it starts an election. Every time the timer is reset, the node
// picks a new random value in this range (see resetElectionTimer).
//
// It has to be well above heartbeatInterval (50ms), so that a slow or lost
// heartbeat or two does not start an election against a healthy leader. It
// also has to be well below the time between real failures, so the cluster is
// rarely without a leader. The paper's example is 150-300ms. Ours is higher
// and wider, to leave room for the 200ms RPC timeout and for slow test machines.
const (
	electionTimeoutMin = 300 * time.Millisecond
	electionTimeoutMax = 600 * time.Millisecond
)

// RequestVoteArgs is what a candidate sends every other node.
type RequestVoteArgs struct {
	Term         int // the candidate's term
	CandidateID  int
	LastLogIndex int // index of the candidate's last log entry
	LastLogTerm  int // term of that entry; together they say how up-to-date its log is
}

// RequestVoteReply is the voter's answer.
type RequestVoteReply struct {
	Term        int  // the voter's term, so a candidate that is behind can catch up
	VoteGranted bool // true if the voter voted for this candidate
}

// resetElectionTimer moves the election deadline a new random amount into the
// future. Caller holds rf.mu.
//
// Why random: if every node waited the same amount, then when the leader died
// they would all time out at the same moment. All of them would become
// candidates and vote for themselves, nobody would get a majority (a split
// vote), and they would all time out together again, forever. With random
// timeouts, one node usually times out well before the rest, and it has asked
// for and won their votes before their own timers run out.
func (rf *Raft) resetElectionTimer() {
	timeout := electionTimeoutMin + rand.N(electionTimeoutMax-electionTimeoutMin)
	rf.electionDeadline = time.Now().Add(timeout)
}

// electionTicker starts an election whenever the deadline passes without the
// timer being reset. Only three things reset it: an AppendEntries from the
// leader of the current term, granting a vote, and starting an election.
// Seeing a newer term on its own does NOT reset it. If it did, a candidate
// whose log is too far behind to ever win could keep pushing back the timers
// of the nodes that could win, just by asking them for votes again and again.
func (rf *Raft) electionTicker() {
	defer rf.wg.Done()
	for {
		rf.mu.Lock()
		if rf.stopped {
			rf.mu.Unlock()
			return
		}
		if rf.role != Leader && !time.Now().Before(rf.electionDeadline) {
			rf.startElection()
		}
		// Sleep until the deadline, then look again: heartbeats may have moved
		// it later in the meantime. A leader has no deadline, so it just checks
		// back now and then in case it has stepped down.
		wait := time.Until(rf.electionDeadline)
		if rf.role == Leader {
			wait = electionTimeoutMin
		}
		rf.mu.Unlock()

		select {
		case <-rf.stopCh:
			return
		case <-time.After(wait):
		}
	}
}

// startElection makes this node a candidate in a new term and asks every other
// node for its vote, all in parallel. Caller holds rf.mu.
func (rf *Raft) startElection() {
	rf.role = Candidate
	rf.currentTerm++        // a new term: every node gets one new vote to give
	rf.votedFor = rf.me     // a candidate always votes for itself
	rf.leaderID = -1        // nobody leads this new term yet
	rf.resetElectionTimer() // if this election goes nowhere (split vote), try again later
	slog.Info("raft: starting election", "node", rf.me, "term", rf.currentTerm)

	term := rf.currentTerm
	args := &RequestVoteArgs{
		Term:         term,
		CandidateID:  rf.me,
		LastLogIndex: rf.lastLogIndex(),
		LastLogTerm:  rf.termAt(rf.lastLogIndex()),
	}
	votes := 1 // our own; guarded by rf.mu like everything else
	if votes > len(rf.peers)/2 {
		rf.becomeLeader() // a 1-node cluster
		return
	}

	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		rf.wg.Add(1)
		go func(peer int) {
			defer rf.wg.Done()
			reply, err := rf.peers[peer].RequestVote(args) // without the lock, as always
			if err != nil {
				return // no answer counts as no vote
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.stopped {
				return
			}
			if reply.Term > rf.currentTerm {
				rf.becomeFollower(reply.Term) // we are behind; this election is over
				return
			}
			// Ignore late answers: by now this election may have been won, lost,
			// or replaced by a newer one.
			if rf.role != Candidate || rf.currentTerm != term || !reply.VoteGranted {
				return
			}
			votes++
			if votes > len(rf.peers)/2 {
				rf.becomeLeader()
			}
		}(peer)
	}
}

// RequestVote is the voter's side of an election. Candidates call it over RPC.
// The numbered rules are the "Receiver implementation" rules for RequestVote
// in Figure 2 of the Raft paper.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.stopped {
		return ErrStopped
	}

	// A newer term: move to it as a follower. We have not voted in it yet.
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}
	reply.Term = rf.currentTerm

	// Rule 1: never vote for a candidate from an older term.
	if args.Term < rf.currentTerm {
		return nil
	}

	// Rule 2, part 1: one vote per term, first come first served. That is what
	// makes two leaders in one term impossible: each needs a majority, and two
	// majorities always share a node, which would have had to vote twice.
	// Voting again for the SAME candidate is fine (our first reply may have
	// been lost, and it is asking again).
	if rf.votedFor != -1 && rf.votedFor != args.CandidateID {
		return nil
	}

	// Rule 2, part 2: only vote for a candidate whose log is at least as
	// up-to-date as ours. This is what stops a node that is missing committed
	// entries from becoming leader and overwriting them.
	if !rf.candidateIsUpToDate(args.LastLogIndex, args.LastLogTerm) {
		return nil
	}

	rf.votedFor = args.CandidateID
	rf.resetElectionTimer() // give this candidate time to win before we compete with it
	reply.VoteGranted = true
	return nil
}

// candidateIsUpToDate reports whether a log that ends at (lastIndex, lastTerm)
// is at least as up-to-date as ours (Raft paper, section 5.4.1). The log whose
// last entry has the higher term wins. If the last terms are equal, the longer
// log wins. Caller holds rf.mu.
//
// Why this keeps committed entries safe: a committed entry is on a majority,
// and a winning candidate got votes from a majority. Two majorities always
// share at least one node. That node has the committed entry, and it only
// voted for a candidate at least as up-to-date as itself, so the candidate has
// the entry too (section 5.4.3 of the paper proves that last step).
func (rf *Raft) candidateIsUpToDate(lastIndex, lastTerm int) bool {
	myLastTerm := rf.termAt(rf.lastLogIndex())
	if lastTerm != myLastTerm {
		return lastTerm > myLastTerm
	}
	return lastIndex >= rf.lastLogIndex()
}

// becomeFollower moves this node to term (if that is newer) and makes it a
// follower. Caller holds rf.mu.
//
// Every node does this as soon as it sees a newer term in any request or
// reply (Figure 2, "Rules for Servers"): its own term is out of date, so if it
// was a leader or a candidate, it no longer is.
func (rf *Raft) becomeFollower(term int) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1 // a new term, a new vote
		rf.leaderID = -1 // we don't know who leads it yet
	}
	if rf.role == Leader {
		// A leader's election timer is long expired, since leaders never reset
		// it. Start a fresh one, or this node would immediately start an
		// election and disrupt whoever replaced it.
		rf.resetElectionTimer()
		// Its replicators notice the change of role and exit on their own.
		rf.nextIndex, rf.matchIndex, rf.triggers = nil, nil, nil
	}
	if rf.role != Follower {
		slog.Info("raft: stepping down", "node", rf.me, "term", rf.currentTerm, "was", rf.role)
	}
	rf.role = Follower
}
