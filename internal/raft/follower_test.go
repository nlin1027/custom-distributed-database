package raft

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// These tests call AppendEntries directly on one follower, with hand-made
// logs, to show what the consistency check does in each situation.

// newFollower returns node 1 of a 3-node cluster, with entries of the given
// terms already in its log, and its term set to the last of them (a node's
// term is never behind its own log). It runs no goroutines, so no election
// timer goes off and it never sends RPCs; tests call its handlers by hand.
func newFollower(t *testing.T, terms ...int) *Raft {
	t.Helper()
	rf := newRaft(1, make([]Peer, 3), make(chan ApplyMsg, 100))
	t.Cleanup(rf.Stop)
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for _, term := range terms {
		rf.log = append(rf.log, LogEntry{Term: term, Command: []byte(fmt.Sprint(term))})
	}
	if len(terms) > 0 {
		rf.currentTerm = terms[len(terms)-1]
	}
	return rf
}

// logTerms returns the term of every entry in rf's log (the placeholder at
// index 0 left out), which is enough to compare logs in these tests.
func logTerms(rf *Raft) []int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	var terms []int
	for _, e := range rf.log[1:] {
		terms = append(terms, e.Term)
	}
	return terms
}

func entries(terms ...int) []LogEntry {
	var es []LogEntry
	for _, term := range terms {
		es = append(es, LogEntry{Term: term, Command: []byte(fmt.Sprint(term))})
	}
	return es
}

func appendEntries(t *testing.T, rf *Raft, args AppendEntriesArgs) bool {
	t.Helper()
	var reply AppendEntriesReply
	if err := rf.AppendEntries(&args, &reply); err != nil {
		t.Fatal(err)
	}
	return reply.Success
}

// The follower is missing entries: the leader wants to add entry 5, but the
// follower only has 2. It must refuse, or its log would have a gap.
func TestConsistencyCheckRejectsMissingEntries(t *testing.T) {
	rf := newFollower(t, 1, 1)

	ok := appendEntries(t, rf, AppendEntriesArgs{Term: 1, PrevLogIndex: 4, PrevLogTerm: 1, Entries: entries(1)})

	if ok {
		t.Fatal("follower accepted entries after a gap in its log")
	}
	if got := logTerms(rf); !slices.Equal(got, []int{1, 1}) {
		t.Fatalf("log changed to %v after a refused append", got)
	}
}

// The follower has a DIFFERENT entry at PrevLogIndex (term 2 instead of 3),
// for example one written by an old leader that crashed. It must refuse.
func TestConsistencyCheckRejectsWrongTerm(t *testing.T) {
	rf := newFollower(t, 1, 1, 2)

	ok := appendEntries(t, rf, AppendEntriesArgs{Term: 3, PrevLogIndex: 3, PrevLogTerm: 3, Entries: entries(3)})

	if ok {
		t.Fatal("follower accepted entries after a mismatched entry")
	}
	if got := logTerms(rf); !slices.Equal(got, []int{1, 1, 2}) {
		t.Fatalf("log changed to %v after a refused append", got)
	}
}

// Once the leader has stepped back far enough that the logs agree, the
// follower deletes its conflicting entries and takes the leader's instead.
func TestConflictingEntriesAreReplaced(t *testing.T) {
	rf := newFollower(t, 1, 1, 2, 2) // entries 3 and 4 came from an old leader

	ok := appendEntries(t, rf, AppendEntriesArgs{Term: 3, PrevLogIndex: 2, PrevLogTerm: 1, Entries: entries(3, 3, 3)})

	if !ok {
		t.Fatal("follower refused entries even though index 2 matched")
	}
	if got := logTerms(rf); !slices.Equal(got, []int{1, 1, 3, 3, 3}) {
		t.Fatalf("log = %v; want [1 1 3 3 3]", got)
	}
}

// A late copy of an OLD AppendEntries arrives after newer ones. Everything in
// it already matches, so the follower must not cut off its newer entries.
func TestStaleAppendDoesNotTruncate(t *testing.T) {
	rf := newFollower(t, 1, 1, 1, 1)

	ok := appendEntries(t, rf, AppendEntriesArgs{Term: 1, PrevLogIndex: 1, PrevLogTerm: 1, Entries: entries(1)})

	if !ok {
		t.Fatal("follower refused a matching append")
	}
	if got := logTerms(rf); !slices.Equal(got, []int{1, 1, 1, 1}) {
		t.Fatalf("log = %v; a stale append must not delete entries", got)
	}
}

// The follower commits what the leader says is committed, but never past the
// last entry it has confirmed it shares with the leader.
func TestFollowerCommitIndex(t *testing.T) {
	rf := newFollower(t)

	appendEntries(t, rf, AppendEntriesArgs{Term: 1, PrevLogIndex: 0, PrevLogTerm: 0, Entries: entries(1, 1, 1), LeaderCommit: 2})
	if got := rf.Status().CommitIndex; got != 2 {
		t.Fatalf("commitIndex = %d; want 2 (the leader's)", got)
	}

	// A heartbeat says the leader has committed up to 10, but we only have 3.
	appendEntries(t, rf, AppendEntriesArgs{Term: 1, PrevLogIndex: 3, PrevLogTerm: 1, LeaderCommit: 10})
	if got := rf.Status().CommitIndex; got != 3 {
		t.Fatalf("commitIndex = %d; want 3 (capped at our last matching entry)", got)
	}
}

// A message from a leader of an older term is refused, and the reply tells
// that leader the newer term, which makes it step down.
func TestRejectsOlderTerm(t *testing.T) {
	rf := newFollower(t)
	rf.mu.Lock()
	rf.currentTerm = 5
	rf.mu.Unlock()

	var reply AppendEntriesReply
	rf.AppendEntries(&AppendEntriesArgs{Term: 4, Entries: entries(4)}, &reply)

	if reply.Success || reply.Term != 5 {
		t.Fatalf("reply = %+v; want Success=false, Term=5", reply)
	}
}

func electionDeadline(rf *Raft) time.Time {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.electionDeadline
}

// A heartbeat from the leader of the current term resets the election timer:
// as long as heartbeats keep coming, the follower never starts an election. A
// message from an old, replaced leader does not count.
func TestHeartbeatResetsElectionTimer(t *testing.T) {
	rf := newFollower(t)
	rf.mu.Lock()
	rf.currentTerm = 2
	rf.electionDeadline = time.Now().Add(-time.Second) // already ran out
	rf.mu.Unlock()

	appendEntries(t, rf, AppendEntriesArgs{Term: 1, LeaderID: 0}) // an old leader
	if electionDeadline(rf).After(time.Now()) {
		t.Fatal("a leader from an older term reset the election timer")
	}

	appendEntries(t, rf, AppendEntriesArgs{Term: 2, LeaderID: 0}) // the current leader
	if !electionDeadline(rf).After(time.Now()) {
		t.Fatal("a heartbeat from the current leader did not reset the election timer")
	}
	if got := rf.Status().Leader; got != 0 {
		t.Fatalf("leader = %d; want 0 (learned from the heartbeat)", got)
	}
}

// A candidate that hears from a leader of its own term has lost that
// election: someone else got a majority first. It goes back to following.
func TestCandidateStepsDownForLeaderOfSameTerm(t *testing.T) {
	rf := newFollower(t)
	rf.mu.Lock()
	rf.role = Candidate
	rf.currentTerm = 4
	rf.votedFor = 1 // itself
	rf.mu.Unlock()

	if !appendEntries(t, rf, AppendEntriesArgs{Term: 4, LeaderID: 2}) {
		t.Fatal("candidate refused the leader of its own term")
	}
	st := rf.Status()
	if st.Role != "follower" || st.Term != 4 || st.Leader != 2 {
		t.Fatalf("role %s, term %d, leader %d; want follower, 4, 2", st.Role, st.Term, st.Leader)
	}
}
