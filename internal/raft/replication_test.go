package raft

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// These tests run whole clusters in one process, connected by a fake network
// (localPeer) that can cut a node off. The fault-injection harness of a later
// stage grows out of this.

var errDisconnected = errors.New("test network: node disconnected")

// localPeer delivers an RPC to node `to` by calling its handler directly.
type localPeer struct {
	c  *testCluster
	to int
}

func (p *localPeer) AppendEntries(args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	if !p.c.up[p.to].Load() {
		return nil, errDisconnected
	}
	reply := &AppendEntriesReply{}
	err := p.c.nodes[p.to].AppendEntries(args, reply)
	return reply, err
}

type testCluster struct {
	t     *testing.T
	nodes []*Raft
	up    []*atomic.Bool // up[i]: can the leader reach node i?

	mu      sync.Mutex
	applied [][]string // applied[i]: commands node i has applied, in order
}

// newTestCluster starts n nodes with node 0 as the fixed leader.
func newTestCluster(t *testing.T, n int) *testCluster {
	c := &testCluster{t: t, nodes: make([]*Raft, n), up: make([]*atomic.Bool, n), applied: make([][]string, n)}
	for i := range c.up {
		c.up[i] = &atomic.Bool{}
		c.up[i].Store(true)
	}
	// Create followers first, so they exist before the leader starts sending.
	for i := n - 1; i >= 0; i-- {
		peers := make([]Peer, n)
		for j := range peers {
			if j != i {
				peers[j] = &localPeer{c: c, to: j}
			}
		}
		applyCh := make(chan ApplyMsg)
		c.nodes[i] = New(i, peers, 0, applyCh)
		go c.collect(i, applyCh)
	}
	t.Cleanup(func() {
		for _, rf := range c.nodes {
			rf.Stop()
		}
	})
	return c
}

func (c *testCluster) collect(i int, applyCh <-chan ApplyMsg) {
	for msg := range applyCh {
		c.mu.Lock()
		c.applied[i] = append(c.applied[i], string(msg.Command))
		c.mu.Unlock()
	}
}

func (c *testCluster) start(command string) {
	c.t.Helper()
	if _, _, ok := c.nodes[0].Start([]byte(command)); !ok {
		c.t.Fatal("node 0 refused Start; it should be the leader")
	}
}

func (c *testCluster) appliedBy(i int) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.applied[i])
}

// waitApplied waits until node i has applied exactly want, in that order.
func (c *testCluster) waitApplied(i int, want []string) {
	c.t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if slices.Equal(c.appliedBy(i), want) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatalf("node %d applied %v; want %v", i, c.appliedBy(i), want)
}

func commands(from, to int) []string {
	var cmds []string
	for i := from; i <= to; i++ {
		cmds = append(cmds, fmt.Sprintf("cmd-%d", i))
	}
	return cmds
}

func TestEveryNodeAppliesTheSameCommands(t *testing.T) {
	c := newTestCluster(t, 3)
	for _, cmd := range commands(1, 20) {
		c.start(cmd)
	}
	for i := range c.nodes {
		c.waitApplied(i, commands(1, 20))
	}
}

// A follower that is unreachable for a while keeps the entries it already had.
// The failed RPCs leave the leader's nextIndex for it unchanged, so when it
// comes back the very first AppendEntries matches and carries every entry it
// missed. (A follower that LOST entries needs the walk-back instead; see
// kvserver's TestRestartedFollowerCatchesUp.)
func TestDisconnectedFollowerCatchesUp(t *testing.T) {
	c := newTestCluster(t, 3)
	for _, cmd := range commands(1, 5) {
		c.start(cmd)
	}
	c.waitApplied(2, commands(1, 5))

	c.up[2].Store(false)
	for _, cmd := range commands(6, 15) {
		c.start(cmd)
	}
	c.waitApplied(0, commands(1, 15)) // nodes 0 and 1 are a majority
	if got := c.appliedBy(2); len(got) != 5 {
		t.Fatalf("disconnected node applied %d commands; want 5", len(got))
	}

	c.up[2].Store(true)
	c.waitApplied(2, commands(1, 15))
}

// With 2 of 3 nodes unreachable, the leader alone is not a majority, so
// nothing new can commit. As soon as one follower is back, it does.
func TestNoCommitWithoutMajority(t *testing.T) {
	c := newTestCluster(t, 3)
	c.up[1].Store(false)
	c.up[2].Store(false)

	c.start("lonely")
	time.Sleep(200 * time.Millisecond) // several heartbeats' worth
	if got := c.nodes[0].Status().CommitIndex; got != 0 {
		t.Fatalf("leader committed index %d without a majority", got)
	}

	c.up[1].Store(true)
	c.waitApplied(0, []string{"lonely"})
}
