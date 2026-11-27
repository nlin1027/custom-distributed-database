// Package storage is the single-node storage engine (layer 1 of the design).
//
// Right now it is just a Go map. It is deliberately "dumb": it knows nothing
// about logs, clients, or replication. The apply loop in kvserver decides WHAT
// gets written and in WHAT ORDER; the store only holds the result.
//
// Planned upgrades (design doc, section 4.1):
//   - an ordered structure instead of a map, so range scans are possible
//   - snapshot and restore, so the Raft log can be compacted
package storage

// MemStore is an in-memory key-value map.
//
// It is NOT safe for concurrent use, on purpose. Only the apply loop touches
// it, one log entry at a time. That single-writer rule is what will make every
// replica end up with the same data once Raft arrives.
type MemStore struct {
	data map[string]string
}

// NewMemStore returns an empty store.
func NewMemStore() *MemStore {
	return &MemStore{data: make(map[string]string)}
}

// Get returns the value for key, and whether the key exists.
func (s *MemStore) Get(key string) (value string, ok bool) {
	value, ok = s.data[key]
	return value, ok
}

// Put sets key to value, replacing any previous value.
func (s *MemStore) Put(key, value string) {
	s.data[key] = value
}

// Delete removes key. Deleting a missing key is not an error.
func (s *MemStore) Delete(key string) {
	delete(s.data, key)
}

// Items returns a copy of every key and value. Tests use it to compare nodes;
// snapshots (a later stage) will need the same thing.
func (s *MemStore) Items() map[string]string {
	items := make(map[string]string, len(s.data))
	for k, v := range s.data {
		items[k] = v
	}
	return items
}

// Len returns the number of keys stored.
func (s *MemStore) Len() int {
	return len(s.data)
}
