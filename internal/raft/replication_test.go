package raft

import (
	"testing"
	"time"
)

// Replication tests from stage 2, now with an elected leader instead of a
// fixed one. The harness is in testcluster_test.go.

func TestEveryNodeAppliesTheSameCommands(t *testing.T) {
	c := newTestCluster(t, 3)
	for _, cmd := range commands(1, 20) {
		c.start(cmd)
	}
	for i := range c.nodes {
		c.waitApplied(i, commands(1, 20))
	}
}

// A follower that is cut off for a while keeps the entries it already had and
// catches up when it comes back.
//
// Since stage 3 there is a twist. While cut off, the follower hears no
// heartbeats, so it times out and starts election after election, each in a
// higher term, which nobody hears. When it comes back, its higher term reaches
// the leader in a reply, and the leader steps down. The returning node cannot
// win the next election (its log is missing entries), so one of the other two
// wins and brings it up to date. Nothing is lost, but the cluster is briefly
// leaderless for no good reason. Pre-Vote prevents it: before raising its term,
// a node first asks whether it could win, and a node that is behind hears no.
func TestDisconnectedFollowerCatchesUp(t *testing.T) {
	c := newTestCluster(t, 3)
	for _, cmd := range commands(1, 5) {
		c.start(cmd)
	}
	leader := c.checkOneLeader()
	oldTerm := c.term(leader)
	f := (leader + 1) % 3
	c.waitApplied(f, commands(1, 5))

	c.disconnect(f)
	for _, cmd := range commands(6, 15) {
		c.start(cmd)
	}
	c.waitApplied(leader, commands(1, 15)) // the leader and the other follower are a majority
	if got := c.commandsApplied(f); len(got) != 5 {
		t.Fatalf("disconnected node applied %d commands; want 5", len(got))
	}
	c.waitFor("the cut-off follower to start an election", func() bool { return c.term(f) > oldTerm })

	c.reconnect(f)
	for i := range c.nodes {
		c.waitApplied(i, commands(1, 15))
	}
	if newLeader := c.checkOneLeader(); newLeader == f || c.term(newLeader) <= oldTerm {
		t.Fatalf("leader is node %d in term %d; want a node other than %d, in a term after %d",
			newLeader, c.term(newLeader), f, oldTerm)
	}
}

// With 2 of 3 nodes unreachable, the leader alone is not a majority, so
// nothing new can commit.
//
// Once one follower is back, the entry does commit, by a roundabout path. The
// follower has been running elections while cut off, so its term is higher,
// and the leader steps down when it hears that term. The follower can't win
// (it lacks the new entry), but the old leader can: it wins a fresh term,
// appends that term's no-op, and committing the no-op commits the entry before
// it. Without the no-op the entry would wait for the next client write.
func TestNoCommitWithoutMajority(t *testing.T) {
	c := newTestCluster(t, 3)
	leader := c.checkOneLeader()
	c.disconnect((leader + 1) % 3)
	c.disconnect((leader + 2) % 3)

	before := c.nodes[leader].Status().CommitIndex
	if _, _, ok := c.nodes[leader].Start([]byte("lonely")); !ok {
		t.Fatal("leader refused Start")
	}
	time.Sleep(200 * time.Millisecond) // several heartbeats' worth
	if got := c.nodes[leader].Status().CommitIndex; got != before {
		t.Fatalf("leader moved commitIndex from %d to %d without a majority", before, got)
	}

	c.reconnect((leader + 1) % 3)
	c.waitApplied(leader, []string{"lonely"})
	c.waitApplied((leader+1)%3, []string{"lonely"})
}
