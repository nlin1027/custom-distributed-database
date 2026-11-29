package raft

import (
	"slices"
	"testing"
	"time"
)

// Election tests (stage 3): whole clusters on the fake network from
// testcluster_test.go, with nodes cut off and plugged back in.

// The nodes elect exactly one leader on their own. After that, its heartbeats
// keep every follower's timer from running out, so nothing changes: same
// leader, same term, for as long as it stays healthy.
func TestInitialElection(t *testing.T) {
	c := newTestCluster(t, 3)
	leader := c.checkOneLeader()
	term := c.term(leader)
	if term < 1 {
		t.Fatalf("leader is in term %d; an election always moves to a new term", term)
	}

	time.Sleep(2 * electionTimeoutMax) // long enough for any timer to run out
	if got := c.checkOneLeader(); got != leader {
		t.Fatalf("leader changed from %d to %d with no failures", leader, got)
	}
	for i := range c.nodes {
		if got := c.term(i); got != term {
			t.Fatalf("node %d is in term %d; want %d (an election happened with no failures)", i, got, term)
		}
	}
}

// Cut off the leader: its heartbeats stop reaching the others, one of them
// times out, and they elect a new leader in a newer term. The old leader keeps
// thinking it leads, because nothing tells it otherwise. When it comes back,
// it hears the newer term and steps down.
func TestReElectionAfterLeaderDisconnect(t *testing.T) {
	c := newTestCluster(t, 3)
	old := c.checkOneLeader()
	oldTerm := c.term(old)

	c.disconnect(old)
	newLeader := c.checkOneLeader() // only looks at connected nodes
	if newLeader == old {
		t.Fatal("the cut-off leader is still the only leader")
	}
	if c.term(newLeader) <= oldTerm {
		t.Fatalf("new leader is in term %d; want a term after %d", c.term(newLeader), oldTerm)
	}
	if _, isLeader := c.nodes[old].GetState(); !isLeader {
		t.Fatal("the cut-off leader should still believe it leads; nothing has told it otherwise")
	}

	c.reconnect(old)
	c.waitFor("the old leader to step down", func() bool {
		_, isLeader := c.nodes[old].GetState()
		return !isLeader
	})
	c.checkOneLeader()
}

// One node on its own is not a majority, so it can never become leader, no
// matter how many elections it runs. Once a second node is back, they elect
// one between them.
func TestNoLeaderWithoutMajority(t *testing.T) {
	c := newTestCluster(t, 3)
	leader := c.checkOneLeader()
	lonely := (leader + 2) % 3
	termBefore := c.term(lonely)
	c.disconnect(leader)
	c.disconnect((leader + 1) % 3)

	time.Sleep(2 * electionTimeoutMax)
	if _, isLeader := c.nodes[lonely].GetState(); isLeader {
		t.Fatal("a single node of three elected itself")
	}
	if c.term(lonely) == termBefore {
		t.Fatal("the lonely node never started an election")
	}

	c.reconnect((leader + 1) % 3)
	if got := c.checkOneLeader(); got == leader {
		t.Fatal("the disconnected old leader was counted")
	}
}

// A node whose log is missing committed entries can never win an election,
// so the entries can't be lost. The voting rule guarantees it: a node only
// votes for a candidate whose log is at least as up-to-date as its own.
func TestStaleLogCandidateLoses(t *testing.T) {
	c := newTestCluster(t, 3)
	leader := c.checkOneLeader()
	behind := (leader + 1) % 3
	upToDate := (leader + 2) % 3

	c.disconnect(behind)
	for _, cmd := range commands(1, 5) {
		c.start(cmd)
	}
	c.waitApplied(upToDate, commands(1, 5)) // committed: the leader and upToDate are a majority

	// The leader fails and the node that missed entries 1-5 comes back. Only
	// two nodes are left, so whoever wins needs both votes. upToDate refuses
	// to vote for behind, so behind can't win; behind does vote for upToDate.
	c.disconnect(leader)
	c.reconnect(behind)
	if got := c.checkOneLeader(); got != upToDate {
		t.Fatalf("node %d won the election; only node %d has every committed entry", got, upToDate)
	}

	// Nothing was lost: the new leader brings the stale node up to date.
	c.start("cmd-6")
	c.waitApplied(behind, commands(1, 6))
	c.waitApplied(upToDate, commands(1, 6))
}

// The leader is cut off and keeps accepting commands it can never commit.
// Meanwhile the others elect a new leader, which commits different entries.
// When the old leader comes back, its uncommitted entries are thrown away and
// replaced by the new leader's (stage 2's "case C", now for real).
//
// This also shows why kvserver checks the term of every applied entry: Start
// gave "lost" an index and a term, and a different entry, from a newer term,
// ends up committed at that index.
func TestDeposedLeaderEntriesAreOverwritten(t *testing.T) {
	c := newTestCluster(t, 3)
	c.start("a")
	for i := range c.nodes {
		c.waitApplied(i, []string{"a"})
	}

	old := c.checkOneLeader()
	c.disconnect(old)
	lostIndex, lostTerm, ok := c.nodes[old].Start([]byte("lost"))
	if !ok {
		t.Fatal("the cut-off leader refused Start; it should still think it leads")
	}

	c.start("b") // goes to the new leader
	newLeader := c.checkOneLeader()
	c.waitApplied(newLeader, []string{"a", "b"})

	c.reconnect(old)
	for i := range c.nodes {
		c.waitApplied(i, []string{"a", "b"}) // "lost" is gone everywhere
	}
	if got := c.appliedAt(old, lostIndex); got.Term == lostTerm {
		t.Fatalf("index %d still holds the entry from term %d", lostIndex, lostTerm)
	}
	if slices.Contains(c.commandsApplied(old), "lost") {
		t.Fatal(`"lost" was applied`)
	}
}
