package kvserver

import (
	"encoding/json"

	"github.com/nlin1027/custom-distributed-database/internal/raft"
)

// DebugInfo is everything one node knows, for the dashboard in app/. The
// database itself never uses it.
type DebugInfo struct {
	Status raft.Status       `json:"status"`
	Log    []LogLine         `json:"log"`
	Map    map[string]string `json:"map"`
}

// LogLine is one log entry with its command decoded.
type LogLine struct {
	Index int `json:"index"`
	Term  int `json:"term"`
	Op    *Op `json:"op"` // nil for a new leader's no-op entry
}

// Debug returns this node's Raft state, its whole log, and its map.
//
// The three are read one after another, not at a single instant, so on a busy
// node they can be a few entries apart. Status is read first: the log only
// grows past a committed entry, never shrinks below one, so the log returned
// always reaches at least as far as Status.CommitIndex.
func (s *Server) Debug() DebugInfo {
	info := DebugInfo{Status: s.raft.Status()}
	entries := s.raft.Log()
	info.Log = make([]LogLine, len(entries))
	for i, e := range entries {
		info.Log[i] = LogLine{Index: i + 1, Term: e.Term}
		if len(e.Command) > 0 {
			var op Op
			if json.Unmarshal(e.Command, &op) == nil {
				info.Log[i].Op = &op
			}
		}
	}

	s.mu.Lock() // applyLoop holds s.mu while it writes the map
	info.Map = s.store.Items()
	s.mu.Unlock()
	return info
}
