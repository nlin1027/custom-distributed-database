package kvserver

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

// maxValueBytes caps the size of a value sent with PUT.
const maxValueBytes = 1 << 20 // 1 MiB

// NewHandler exposes s to clients over HTTP:
//
//	GET    /kv/{key}   200 with the value as the body, or 404 if missing
//	PUT    /kv/{key}   204; the request body is the value
//	DELETE /kv/{key}   204
//	GET    /status     this node's Raft state as JSON (for debugging)
//
// Only the leader serves /kv; any other node answers 503 "not the leader".
// Stage 4 adds a leader hint to that answer and a client that follows it.
func NewHandler(s *Server) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		enc.Encode(s.Status())
	})

	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		value, found, err := s.Get(r.Context(), r.PathValue("key"))
		if err != nil {
			writeError(w, err)
			return
		}
		if !found {
			http.Error(w, "key not found", http.StatusNotFound)
			return
		}
		io.WriteString(w, value)
	})

	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValueBytes))
		if err != nil {
			http.Error(w, "could not read value: "+err.Error(), http.StatusBadRequest)
			return
		}
		if err := s.Put(r.Context(), r.PathValue("key"), string(body)); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("DELETE /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		if err := s.Delete(r.Context(), r.PathValue("key")); err != nil {
			writeError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	return mux
}

func writeError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	if errors.Is(err, ErrStopped) || errors.Is(err, ErrNotLeader) || errors.Is(err, ErrLeaderChanged) {
		status = http.StatusServiceUnavailable
	}
	http.Error(w, err.Error(), status)
}
