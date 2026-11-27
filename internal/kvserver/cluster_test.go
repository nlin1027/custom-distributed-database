package kvserver

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"testing"
	"time"
)

// These tests run a real 3-node cluster inside the test process: three
// Servers, each with its own Raft, map, and TCP listener on 127.0.0.1, talking
// to each other over real sockets. Node 0 is the fixed leader.

type cluster struct {
	t       *testing.T
	configs []Config
	nodes   []*Server // nodes[i] is nil while node i is stopped
}

func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	addrs := freeAddrs(t, n)
	c := &cluster{t: t, nodes: make([]*Server, n)}
	for i := 0; i < n; i++ {
		c.configs = append(c.configs, Config{ID: i, Peers: addrs, Leader: 0})
	}
	for i := 0; i < n; i++ {
		c.start(i)
	}
	t.Cleanup(func() {
		for _, s := range c.nodes {
			if s != nil {
				s.Stop()
			}
		}
	})
	return c
}

// freeAddrs finds n TCP ports that are free right now.
func freeAddrs(t *testing.T, n int) []string {
	t.Helper()
	var addrs []string
	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addrs = append(addrs, ln.Addr().String())
		ln.Close()
	}
	return addrs
}

// start starts node i. If it ran before, this is a restart: it comes back
// with an EMPTY log and map, because nothing is saved to disk until stage 5.
func (c *cluster) start(i int) {
	c.t.Helper()
	s, err := New(c.configs[i])
	if err != nil {
		c.t.Fatalf("start node %d: %v", i, err)
	}
	c.nodes[i] = s
}

// stop shuts node i down, like a crash: it stops answering the leader.
func (c *cluster) stop(i int) {
	c.nodes[i].Stop()
	c.nodes[i] = nil
}

func (c *cluster) leader() *Server { return c.nodes[0] }

// mapOf returns a copy of node i's map.
func (c *cluster) mapOf(i int) map[string]string {
	s := c.nodes[i]
	s.mu.Lock() // applyLoop holds s.mu while it writes the map
	defer s.mu.Unlock()
	return s.store.Items()
}

// waitForMatchingMaps waits until every running node's map equals the
// leader's. Followers lag a little: they learn that an entry is committed
// from the leader's next AppendEntries or heartbeat.
func (c *cluster) waitForMatchingMaps() {
	c.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		want := c.mapOf(0)
		allMatch := true
		for i := range c.nodes {
			if c.nodes[i] != nil && !maps.Equal(c.mapOf(i), want) {
				allMatch = false
			}
		}
		if allMatch {
			return
		}
		if time.Now().After(deadline) {
			for i := range c.nodes {
				if c.nodes[i] != nil {
					c.t.Logf("node %d: %d keys, %+v", i, len(c.mapOf(i)), c.nodes[i].Status())
				}
			}
			c.t.Fatal("maps did not match in time")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (c *cluster) put(key, value string) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.leader().Put(ctx, key, value); err != nil {
		c.t.Fatalf("Put(%s): %v", key, err)
	}
}

// Write to the leader; all three maps end up identical.
func TestClusterMapsMatch(t *testing.T) {
	c := newCluster(t, 3)

	for i := 0; i < 20; i++ {
		c.put(fmt.Sprintf("key%d", i), fmt.Sprintf("value%d", i))
	}
	ctx := testContext(t)
	c.leader().Delete(ctx, "key3")
	c.leader().Put(ctx, "key4", "changed")

	c.waitForMatchingMaps()
	if got := len(c.mapOf(2)); got != 19 {
		t.Fatalf("node 2 has %d keys; want 19", got)
	}
}

// With one follower down, the leader and the other follower are still a
// majority (2 of 3), so writes still commit.
func TestWritesCommitWithOneFollowerDown(t *testing.T) {
	c := newCluster(t, 3)
	c.stop(2)

	for i := 0; i < 10; i++ {
		c.put(fmt.Sprintf("key%d", i), "v") // put fails the test if this does not commit
	}
	c.waitForMatchingMaps() // compares nodes 0 and 1
}

// A follower that restarts comes back empty (no persistence yet). The leader's
// consistency check walks nextIndex all the way back to 1 and resends the
// whole log, and the follower rebuilds its map by applying every entry.
func TestRestartedFollowerCatchesUp(t *testing.T) {
	c := newCluster(t, 3)
	for i := 0; i < 5; i++ {
		c.put(fmt.Sprintf("before%d", i), "v")
	}

	c.stop(2)
	for i := 0; i < 5; i++ {
		c.put(fmt.Sprintf("during%d", i), "v")
	}

	c.start(2)
	c.waitForMatchingMaps()
	if got := len(c.mapOf(2)); got != 10 {
		t.Fatalf("restarted node has %d keys; want 10", got)
	}

	// And it keeps up with new writes.
	c.put("after", "v")
	c.waitForMatchingMaps()
}

// With both followers down, the leader alone is not a majority, so a write
// cannot commit and the client times out. But the entry is still in the
// leader's log: once a follower is back, it commits after all. A timeout does
// not mean the write failed.
func TestNoCommitWithoutMajority(t *testing.T) {
	c := newCluster(t, 3)
	c.stop(1)
	c.stop(2)

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := c.leader().Put(ctx, "k", "v"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Put without a majority: err = %v; want a timeout", err)
	}
	if _, ok := c.mapOf(0)["k"]; ok {
		t.Fatal("leader applied a write that was never committed")
	}

	c.start(1)
	deadline := time.Now().Add(3 * time.Second)
	for c.mapOf(0)["k"] != "v" {
		if time.Now().After(deadline) {
			t.Fatal("write never committed after a follower came back")
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.waitForMatchingMaps()
}

// Followers refuse client requests; only the leader takes them.
func TestFollowerRejectsRequests(t *testing.T) {
	c := newCluster(t, 3)
	if err := c.nodes[1].Put(testContext(t), "k", "v"); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("Put on a follower: err = %v; want ErrNotLeader", err)
	}
}
