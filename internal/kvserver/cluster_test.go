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
// to each other over real sockets. There is no fixed leader: the nodes elect
// one, and the tests ask the cluster who it is.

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
		c.configs = append(c.configs, Config{ID: i, Peers: addrs})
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
// with an EMPTY log and map, in term 0, because nothing is saved to disk until
// stage 5.
func (c *cluster) start(i int) {
	c.t.Helper()
	s, err := New(c.configs[i])
	if err != nil {
		c.t.Fatalf("start node %d: %v", i, err)
	}
	c.nodes[i] = s
}

// stop shuts node i down, like a crash: it stops answering everyone.
func (c *cluster) stop(i int) {
	c.nodes[i].Stop()
	c.nodes[i] = nil
}

// leader waits until some running node is leader and returns its ID. If two
// running nodes both think they lead (an old leader that has not heard about
// a newer term yet), the one in the newer term is the real leader.
func (c *cluster) leader() int {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		best, bestTerm := -1, 0
		for i, s := range c.nodes {
			if s == nil {
				continue
			}
			if st := s.Status(); st.Role == "leader" && st.Term > bestTerm {
				best, bestTerm = i, st.Term
			}
		}
		if best >= 0 {
			return best
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader was elected")
	return -1
}

// follower returns the ID of a running node that is not the leader.
func (c *cluster) follower() int {
	c.t.Helper()
	leader := c.leader()
	for i, s := range c.nodes {
		if s != nil && i != leader {
			return i
		}
	}
	c.t.Fatal("no running follower")
	return -1
}

// mapOf returns a copy of node i's map.
func (c *cluster) mapOf(i int) map[string]string {
	s := c.nodes[i]
	s.mu.Lock() // applyLoop holds s.mu while it writes the map
	defer s.mu.Unlock()
	return s.store.Items()
}

// waitForMatchingMaps waits until every running node has the same map.
// Followers lag a little: they learn that an entry is committed from the
// leader's next AppendEntries or heartbeat.
func (c *cluster) waitForMatchingMaps() {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var want map[string]string
		allMatch := true
		for i, s := range c.nodes {
			if s == nil {
				continue
			}
			if m := c.mapOf(i); want == nil {
				want = m
			} else if !maps.Equal(m, want) {
				allMatch = false
			}
		}
		if allMatch {
			return
		}
		if time.Now().After(deadline) {
			for i, s := range c.nodes {
				if s != nil {
					c.t.Logf("node %d: %d keys, %+v", i, len(c.mapOf(i)), s.Status())
				}
			}
			c.t.Fatal("maps did not match in time")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// put writes key=value through the current leader.
//
// If leadership moves while the request is in flight, it fails with
// ErrNotLeader or ErrLeaderChanged. Both mean the write definitely did NOT
// happen, so it is safe to find the leader again and retry. (A timeout would
// not be: the write might have happened.) Stage 4's client library does this
// for real clients.
func (c *cluster) put(key, value string) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		err := c.nodes[c.leader()].Put(ctx, key, value)
		if err == nil {
			return
		}
		if !errors.Is(err, ErrNotLeader) && !errors.Is(err, ErrLeaderChanged) {
			c.t.Fatalf("Put(%s): %v", key, err)
		}
	}
}

// Write to the leader; all three maps end up identical.
func TestClusterMapsMatch(t *testing.T) {
	c := newCluster(t, 3)

	for i := 0; i < 20; i++ {
		c.put(fmt.Sprintf("key%d", i), fmt.Sprintf("value%d", i))
	}
	ctx := testContext(t)
	leader := c.nodes[c.leader()]
	leader.Delete(ctx, "key3")
	leader.Put(ctx, "key4", "changed")

	c.waitForMatchingMaps()
	if got := len(c.mapOf(2)); got != 19 {
		t.Fatalf("node 2 has %d keys; want 19", got)
	}
}

// With one follower down, the leader and the other follower are still a
// majority (2 of 3), so writes still commit.
func TestWritesCommitWithOneFollowerDown(t *testing.T) {
	c := newCluster(t, 3)
	c.stop(c.follower())

	for i := 0; i < 10; i++ {
		c.put(fmt.Sprintf("key%d", i), "v") // put fails the test if this does not commit
	}
	c.waitForMatchingMaps() // compares the two running nodes
}

// A follower that restarts comes back empty (no persistence yet). The leader's
// consistency check walks nextIndex all the way back to 1 and resends the
// whole log, and the follower rebuilds its map by applying every entry.
func TestRestartedFollowerCatchesUp(t *testing.T) {
	c := newCluster(t, 3)
	for i := 0; i < 5; i++ {
		c.put(fmt.Sprintf("before%d", i), "v")
	}

	f := c.follower()
	c.stop(f)
	for i := 0; i < 5; i++ {
		c.put(fmt.Sprintf("during%d", i), "v")
	}

	c.start(f)
	c.waitForMatchingMaps()
	if got := len(c.mapOf(f)); got != 10 {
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
//
// The leader stays leader the whole time, even though it can reach nobody. In
// plain Raft a leader only steps down when it hears of a newer term. (etcd
// adds "check quorum": a leader that can't reach a majority steps down.)
func TestNoCommitWithoutMajority(t *testing.T) {
	c := newCluster(t, 3)
	leader := c.leader()
	for i := range c.nodes {
		if i != leader {
			c.stop(i)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := c.nodes[leader].Put(ctx, "k", "v"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Put without a majority: err = %v; want a timeout", err)
	}
	if _, ok := c.mapOf(leader)["k"]; ok {
		t.Fatal("leader applied a write that was never committed")
	}

	c.start((leader + 1) % 3)
	deadline := time.Now().Add(5 * time.Second)
	for c.mapOf(leader)["k"] != "v" {
		if time.Now().After(deadline) {
			t.Fatal("write never committed after a follower came back")
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.waitForMatchingMaps()
}

// Only the leader takes client requests.
func TestFollowerRejectsRequests(t *testing.T) {
	c := newCluster(t, 3)
	if err := c.nodes[c.follower()].Put(testContext(t), "k", "v"); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("Put on a follower: err = %v; want ErrNotLeader", err)
	}
}

// The stage 3 test: kill the leader. The other two stop getting heartbeats,
// one of them times out and wins an election in a newer term, and every write
// the old leader committed is still there. When the old leader comes back, it
// rejoins as a follower.
func TestLeaderFailover(t *testing.T) {
	c := newCluster(t, 3)
	for i := 0; i < 10; i++ {
		c.put(fmt.Sprintf("key%d", i), fmt.Sprintf("value%d", i))
	}
	old := c.leader()
	oldTerm := c.nodes[old].Status().Term

	c.stop(old)
	stoppedAt := time.Now()
	newLeader := c.leader()
	t.Logf("node %d took over from node %d after %v", newLeader, old, time.Since(stoppedAt).Round(time.Millisecond))
	if term := c.nodes[newLeader].Status().Term; term <= oldTerm {
		t.Fatalf("new leader is in term %d; want a term after %d", term, oldTerm)
	}

	// The data survived: every committed write is readable from the new leader.
	for i := 0; i < 10; i++ {
		key, want := fmt.Sprintf("key%d", i), fmt.Sprintf("value%d", i)
		got, found, err := c.nodes[newLeader].Get(testContext(t), key)
		if err != nil || !found || got != want {
			t.Fatalf("Get(%s) on the new leader = %q, %v, %v; want %q", key, got, found, err, want)
		}
	}
	c.put("after-failover", "v") // and it takes new writes

	// The old leader comes back (empty: no persistence until stage 5), learns
	// the newer term from the new leader's heartbeats, and follows it.
	c.start(old)
	c.waitForMatchingMaps()
	if st := c.nodes[old].Status(); st.Role != "follower" || st.Leader != newLeader {
		t.Fatalf("old leader came back as %s following %d; want a follower of %d", st.Role, st.Leader, newLeader)
	}
}

// Three failovers in a row, each followed by the dead node restarting. Every
// write survives all of them.
func TestRepeatedFailovers(t *testing.T) {
	c := newCluster(t, 3)
	want := make(map[string]string)
	for round := 0; round < 3; round++ {
		for i := 0; i < 5; i++ {
			key := fmt.Sprintf("round%d-key%d", round, i)
			c.put(key, "v")
			want[key] = "v"
		}

		old := c.leader()
		c.stop(old)
		key := fmt.Sprintf("round%d-after-failover", round)
		c.put(key, "v") // waits for the new leader
		want[key] = "v"

		c.start(old)
		c.waitForMatchingMaps()
	}
	if got := c.mapOf(c.leader()); !maps.Equal(got, want) {
		t.Fatalf("after 3 failovers the map has %d keys; want %d", len(got), len(want))
	}
}
