package consensus

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// Entries come out of applyCh in the order they went in, numbered 1, 2, 3, ...
func TestEntriesAreAppliedInOrder(t *testing.T) {
	applyCh := make(chan ApplyMsg)
	n := NewSingleNode(applyCh)
	defer n.Stop()

	const count = 100
	go func() {
		for i := 1; i <= count; i++ {
			n.Start([]byte(fmt.Sprint(i)))
		}
	}()

	for want := 1; want <= count; want++ {
		msg := <-applyCh
		if msg.Index != want {
			t.Fatalf("got index %d; want %d", msg.Index, want)
		}
		if string(msg.Command) != fmt.Sprint(want) {
			t.Fatalf("index %d has command %q; want %q", msg.Index, msg.Command, fmt.Sprint(want))
		}
	}
}

// Many goroutines calling Start at once: each gets its own index, and the
// command applied at an index is the one whose Start returned that index.
func TestConcurrentStarts(t *testing.T) {
	applyCh := make(chan ApplyMsg)
	n := NewSingleNode(applyCh)
	defer n.Stop()

	const count = 200
	var mu sync.Mutex
	commandAt := make(map[int]string) // index returned by Start -> command

	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			cmd := fmt.Sprintf("cmd-%d", i)
			index, isLeader := n.Start([]byte(cmd))
			if !isLeader {
				t.Errorf("single node should always be leader")
			}
			mu.Lock()
			if prev, dup := commandAt[index]; dup {
				t.Errorf("index %d given to both %q and %q", index, prev, cmd)
			}
			commandAt[index] = cmd
			mu.Unlock()
		}(i)
	}

	var applied []ApplyMsg
	for want := 1; want <= count; want++ {
		msg := <-applyCh
		if msg.Index != want {
			t.Fatalf("got index %d; want %d", msg.Index, want)
		}
		applied = append(applied, msg)
	}
	wg.Wait() // every Start has returned, so commandAt is complete

	if len(commandAt) != count {
		t.Fatalf("Start handed out %d distinct indexes; want %d", len(commandAt), count)
	}
	for _, msg := range applied {
		if string(msg.Command) != commandAt[msg.Index] {
			t.Fatalf("index %d applied %q, but Start gave that index to %q",
				msg.Index, msg.Command, commandAt[msg.Index])
		}
	}
}

func TestStopClosesApplyCh(t *testing.T) {
	applyCh := make(chan ApplyMsg)
	n := NewSingleNode(applyCh)
	n.Stop()

	select {
	case _, open := <-applyCh:
		if open {
			t.Fatal("expected applyCh to be closed, got a message")
		}
	case <-time.After(time.Second):
		t.Fatal("applyCh was not closed after Stop")
	}

	if _, isLeader := n.Start([]byte("x")); isLeader {
		t.Fatal("a stopped node must not accept commands")
	}
}
