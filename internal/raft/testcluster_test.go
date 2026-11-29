package raft

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The test harness: whole clusters in one process, connected by a fake
// network (localPeer) that can cut any node off. The fault-injection harness
// of a later stage (delays, drops, reordering, partitions) grows out of this.

var errDisconnected = errors.New("test network: node disconnected")

// localPeer carries RPCs from node `from` to node `to` by calling to's handler
// directly. Like a network cable, it fails if either end is unplugged: a
// disconnected node can neither send nor receive.
type localPeer struct {
	c        *testCluster
	from, to int
}

func (p *localPeer) connected() bool {
	return p.c.up[p.from].Load() && p.c.up[p.to].Load()
}

func (p *localPeer) AppendEntries(args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	if !p.connected() {
		return nil, errDisconnected
	}
	reply := &AppendEntriesReply{}
	err := p.c.nodes[p.to].AppendEntries(args, reply)
	return reply, err
}

func (p *localPeer) RequestVote(args *RequestVoteArgs) (*RequestVoteReply, error) {
	if !p.connected() {
		return nil, errDisconnected
	}
	reply := &RequestVoteReply{}
	err := p.c.nodes[p.to].RequestVote(args, reply)
	return reply, err
}

type testCluster struct {
	t     *testing.T
	nodes []*Raft
	up    []*atomic.Bool // up[i]: is node i connected to the network?

	mu      sync.Mutex
	applied [][]ApplyMsg // applied[i]: every entry node i has applied, in order
}

// newTestCluster starts n nodes. None of them is leader yet: they elect one.
func newTestCluster(t *testing.T, n int) *testCluster {
	c := &testCluster{t: t, nodes: make([]*Raft, n), up: make([]*atomic.Bool, n), applied: make([][]ApplyMsg, n)}
	for i := range c.up {
		c.up[i] = &atomic.Bool{}
		c.up[i].Store(true)
	}
	// Build every node before starting any, so no node can send an RPC to a
	// node that does not exist yet.
	for i := range c.nodes {
		peers := make([]Peer, n)
		for j := range peers {
			if j != i {
				peers[j] = &localPeer{c: c, from: i, to: j}
			}
		}
		applyCh := make(chan ApplyMsg)
		c.nodes[i] = newRaft(i, peers, applyCh)
		go c.collect(i, applyCh)
	}
	for _, rf := range c.nodes {
		rf.start()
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
		c.applied[i] = append(c.applied[i], msg)
		c.mu.Unlock()
	}
}

// disconnect cuts node i off from every other node, in both directions. It
// keeps running and keeps its state, like a machine whose cable was pulled.
func (c *testCluster) disconnect(i int) { c.up[i].Store(false) }

// reconnect plugs node i back in.
func (c *testCluster) reconnect(i int) { c.up[i].Store(true) }

// checkOneLeader waits until some connected node is leader and returns its ID.
//
// It fails the test if it ever sees two leaders in the SAME term: that would
// break Election Safety, Raft's most basic rule. Two leaders in DIFFERENT
// terms can happen for a moment (an old leader that was cut off doesn't know
// it has been replaced), and then the newer term's leader is the real one.
func (c *testCluster) checkOneLeader() int {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		leaders := make(map[int][]int) // term -> connected nodes leading it
		for i, rf := range c.nodes {
			if !c.up[i].Load() {
				continue
			}
			if term, isLeader := rf.GetState(); isLeader {
				leaders[term] = append(leaders[term], i)
			}
		}
		newest := -1
		for term, ids := range leaders {
			if len(ids) > 1 {
				c.t.Fatalf("term %d has two leaders: %v", term, ids)
			}
			newest = max(newest, term)
		}
		if newest >= 0 {
			return leaders[newest][0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader was elected")
	return -1
}

// term returns node i's current term.
func (c *testCluster) term(i int) int {
	term, _ := c.nodes[i].GetState()
	return term
}

// start submits command to the current leader and returns the index and term
// its entry got. If leadership moves between finding the leader and calling
// Start, it looks again.
func (c *testCluster) start(command string) (index, term int) {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		index, term, ok := c.nodes[c.checkOneLeader()].Start([]byte(command))
		if ok {
			return index, term
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatalf("no leader would accept %q", command)
	return 0, 0
}

// commandsApplied returns the commands node i has applied, in order. No-op
// entries are left out, since they carry no command.
func (c *testCluster) commandsApplied(i int) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var cmds []string
	for _, msg := range c.applied[i] {
		if len(msg.Command) > 0 {
			cmds = append(cmds, string(msg.Command))
		}
	}
	return cmds
}

// appliedAt returns the entry node i applied at index.
func (c *testCluster) appliedAt(i, index int) ApplyMsg {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, msg := range c.applied[i] {
		if msg.Index == index {
			return msg
		}
	}
	c.t.Fatalf("node %d has not applied index %d", i, index)
	return ApplyMsg{}
}

// waitApplied waits until node i has applied exactly the commands in want, in
// that order.
func (c *testCluster) waitApplied(i int, want []string) {
	c.t.Helper()
	c.waitFor(fmt.Sprintf("node %d to apply %v", i, want), func() bool {
		got := c.commandsApplied(i)
		if len(got) != len(want) {
			return false
		}
		for j := range got {
			if got[j] != want[j] {
				return false
			}
		}
		return true
	})
}

// waitFor waits until cond is true, or fails the test after 5 seconds.
func (c *testCluster) waitFor(what string, cond func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			for i, rf := range c.nodes {
				c.t.Logf("node %d (connected=%v): %+v, applied %v", i, c.up[i].Load(), rf.Status(), c.commandsApplied(i))
			}
			c.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func commands(from, to int) []string {
	var cmds []string
	for i := from; i <= to; i++ {
		cmds = append(cmds, fmt.Sprintf("cmd-%d", i))
	}
	return cmds
}
