package storage

import "testing"

func TestPutGetDelete(t *testing.T) {
	s := NewMemStore()

	if _, ok := s.Get("a"); ok {
		t.Fatal("empty store should not have key a")
	}

	s.Put("a", "1")
	if v, ok := s.Get("a"); !ok || v != "1" {
		t.Fatalf("Get(a) = %q, %v; want \"1\", true", v, ok)
	}

	s.Put("a", "2") // overwrite
	if v, _ := s.Get("a"); v != "2" {
		t.Fatalf("after overwrite Get(a) = %q; want \"2\"", v)
	}

	s.Delete("a")
	if _, ok := s.Get("a"); ok {
		t.Fatal("key a should be gone after Delete")
	}
	s.Delete("a") // deleting a missing key is fine

	if s.Len() != 0 {
		t.Fatalf("Len() = %d; want 0", s.Len())
	}
}
