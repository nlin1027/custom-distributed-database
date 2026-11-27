package kvserver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// newTestServer starts a single-node server (it is its own majority).
func newTestServer(t *testing.T) *Server {
	t.Helper()
	s, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Stop)
	return s
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func mustGet(t *testing.T, s *Server, key string) (string, bool) {
	t.Helper()
	value, found, err := s.Get(testContext(t), key)
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	return value, found
}

func TestPutGetDelete(t *testing.T) {
	s := newTestServer(t)
	ctx := testContext(t)

	if _, found := mustGet(t, s, "name"); found {
		t.Fatal("missing key should not be found")
	}

	if err := s.Put(ctx, "name", "raft"); err != nil {
		t.Fatal(err)
	}
	if v, found := mustGet(t, s, "name"); !found || v != "raft" {
		t.Fatalf("Get = %q, %v; want \"raft\", true", v, found)
	}

	if err := s.Put(ctx, "name", "paxos"); err != nil {
		t.Fatal(err)
	}
	if v, _ := mustGet(t, s, "name"); v != "paxos" {
		t.Fatalf("after overwrite Get = %q; want \"paxos\"", v)
	}

	if err := s.Delete(ctx, "name"); err != nil {
		t.Fatal(err)
	}
	if _, found := mustGet(t, s, "name"); found {
		t.Fatal("key should be gone after Delete")
	}
}

// Every request, reads included, takes one log entry, in the order the
// requests were made.
func TestEveryRequestIsALogEntry(t *testing.T) {
	s := newTestServer(t)
	ctx := testContext(t)

	s.Put(ctx, "a", "1")  // index 1
	s.Get(ctx, "a")       // index 2
	s.Delete(ctx, "a")    // index 3
	s.Get(ctx, "missing") // index 4

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastApplied != 4 {
		t.Fatalf("lastApplied = %d; want 4", s.lastApplied)
	}
}

// Many clients at once. Each writes its own keys, then reads them back.
func TestConcurrentClients(t *testing.T) {
	s := newTestServer(t)
	ctx := testContext(t)

	const clients, perClient = 20, 50
	var wg sync.WaitGroup
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			for i := 0; i < perClient; i++ {
				key := fmt.Sprintf("client%d-key%d", c, i)
				if err := s.Put(ctx, key, key+"-value"); err != nil {
					t.Errorf("Put(%s): %v", key, err)
					return
				}
			}
		}(c)
	}
	wg.Wait()

	for c := 0; c < clients; c++ {
		for i := 0; i < perClient; i++ {
			key := fmt.Sprintf("client%d-key%d", c, i)
			if v, found := mustGet(t, s, key); !found || v != key+"-value" {
				t.Fatalf("Get(%s) = %q, %v", key, v, found)
			}
		}
	}
}

func TestStoppedServerRejectsRequests(t *testing.T) {
	s := newTestServer(t)
	s.Stop()
	s.Stop() // stopping twice is fine

	if err := s.Put(testContext(t), "a", "1"); !errors.Is(err, ErrStopped) {
		t.Fatalf("Put after Stop: err = %v; want ErrStopped", err)
	}
}

func TestHTTP(t *testing.T) {
	ts := httptest.NewServer(NewHandler(newTestServer(t)))
	defer ts.Close()

	do := func(method, path, body string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(method, ts.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}

	if code, _ := do("GET", "/kv/color", ""); code != http.StatusNotFound {
		t.Fatalf("GET missing key: status %d; want 404", code)
	}
	if code, _ := do("PUT", "/kv/color", "blue"); code != http.StatusNoContent {
		t.Fatalf("PUT: status %d; want 204", code)
	}
	if code, body := do("GET", "/kv/color", ""); code != http.StatusOK || body != "blue" {
		t.Fatalf("GET: status %d body %q; want 200 \"blue\"", code, body)
	}
	if code, _ := do("DELETE", "/kv/color", ""); code != http.StatusNoContent {
		t.Fatalf("DELETE: status %d; want 204", code)
	}
	if code, _ := do("GET", "/kv/color", ""); code != http.StatusNotFound {
		t.Fatalf("GET after DELETE: status %d; want 404", code)
	}
}
