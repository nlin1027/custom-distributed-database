package raft

import "testing"

// These tests call RequestVote directly on one node (built by newFollower in
// follower_test.go, with no timers running), to show each voting rule on its
// own.

func requestVote(t *testing.T, rf *Raft, args RequestVoteArgs) RequestVoteReply {
	t.Helper()
	var reply RequestVoteReply
	if err := rf.RequestVote(&args, &reply); err != nil {
		t.Fatal(err)
	}
	return reply
}

// One vote per term, first come first served. That is why a term can never
// have two leaders: both would need a majority, and two majorities share a
// node, which would have had to vote twice.
func TestOneVotePerTerm(t *testing.T) {
	rf := newFollower(t) // node 1, empty log, term 0

	if !requestVote(t, rf, RequestVoteArgs{Term: 1, CandidateID: 0}).VoteGranted {
		t.Fatal("refused the first candidate of term 1")
	}
	if requestVote(t, rf, RequestVoteArgs{Term: 1, CandidateID: 2}).VoteGranted {
		t.Fatal("voted for a second candidate in term 1")
	}
	// The same candidate asking again (its first reply may have been lost)
	// gets the same answer.
	if !requestVote(t, rf, RequestVoteArgs{Term: 1, CandidateID: 0}).VoteGranted {
		t.Fatal("refused a repeated request from the candidate it already voted for")
	}
	// A new term brings a new vote.
	if !requestVote(t, rf, RequestVoteArgs{Term: 2, CandidateID: 2}).VoteGranted {
		t.Fatal("refused a candidate in a new term")
	}
}

// A voter refuses a candidate whose log is less up-to-date than its own. The
// last entry's term is compared first; length only breaks a tie.
func TestStaleLogLosesVote(t *testing.T) {
	// The voter's log has terms [1 1 2]: its last entry is index 3, term 2.
	tests := []struct {
		name                string
		lastIndex, lastTerm int
		granted             bool
	}{
		{"older last term, even with a longer log", 10, 1, false},
		{"same last term, shorter log", 2, 2, false},
		{"same last term, same length", 3, 2, true},
		{"same last term, longer log", 5, 2, true},
		{"newer last term, even with a shorter log", 1, 3, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rf := newFollower(t, 1, 1, 2)
			reply := requestVote(t, rf, RequestVoteArgs{
				Term: 3, CandidateID: 0, LastLogIndex: tt.lastIndex, LastLogTerm: tt.lastTerm,
			})
			if reply.VoteGranted != tt.granted {
				t.Fatalf("candidate log ending at (index %d, term %d): granted = %v; want %v",
					tt.lastIndex, tt.lastTerm, reply.VoteGranted, tt.granted)
			}
		})
	}
}

// A candidate from an older term is refused, and the reply tells it the newer
// term so it can catch up.
func TestVoteRejectsOlderTerm(t *testing.T) {
	rf := newFollower(t)
	rf.mu.Lock()
	rf.currentTerm = 5
	rf.mu.Unlock()

	reply := requestVote(t, rf, RequestVoteArgs{Term: 4, CandidateID: 0})
	if reply.VoteGranted || reply.Term != 5 {
		t.Fatalf("reply = %+v; want VoteGranted=false, Term=5", reply)
	}
}

// Any message with a newer term makes a leader step down: there may be a newer
// leader, and there certainly is a newer election. That holds even for a vote
// request it refuses because the candidate's log is stale.
func TestNewerTermMakesLeaderStepDown(t *testing.T) {
	rf := newFollower(t, 1, 1, 2) // term 2
	rf.mu.Lock()
	rf.role = Leader
	rf.mu.Unlock()

	reply := requestVote(t, rf, RequestVoteArgs{Term: 3, CandidateID: 0, LastLogIndex: 1, LastLogTerm: 1})
	if reply.VoteGranted {
		t.Fatal("voted for a candidate with a stale log")
	}
	if st := rf.Status(); st.Role != "follower" || st.Term != 3 || st.VotedFor != -1 {
		t.Fatalf("after a newer term: role %s, term %d, votedFor %d; want follower, 3, -1", st.Role, st.Term, st.VotedFor)
	}
}

// The commit rule, and why a new leader appends a no-op. A leader only counts
// replicas of entries from its own term. An older entry on a majority is not
// committed by that alone; it gets committed along with the first entry of
// the leader's own term that reaches a majority.
func TestLeaderOnlyCommitsEntriesFromItsOwnTerm(t *testing.T) {
	// Node 1 has just won term 3. Its log holds entries from earlier leaders,
	// in terms 1, 1, 2, and node 2 has all of them too.
	rf := newFollower(t, 1, 1, 2)
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.currentTerm = 3
	rf.role = Leader
	rf.matchIndex = []int{0, 3, 3}

	// Nodes 1 and 2 are a majority, but entry 3 is from term 2: not counted.
	rf.advanceCommitIndex()
	if rf.commitIndex != 0 {
		t.Fatalf("commitIndex = %d; a leader must not commit an older term's entry by counting replicas", rf.commitIndex)
	}

	// The term-3 no-op reaches node 2. Committing it commits 1-3 as well.
	rf.log = append(rf.log, LogEntry{Term: 3})
	rf.matchIndex = []int{0, 4, 4}
	rf.advanceCommitIndex()
	if rf.commitIndex != 4 {
		t.Fatalf("commitIndex = %d; want 4", rf.commitIndex)
	}
}
