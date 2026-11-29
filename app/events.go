package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// eventLog keeps the most recent log messages at Info level and above, so the
// page can show elections as they happen. Raft logs every election it starts,
// every win, and every step-down at Info (internal/raft/election.go and
// leader.go), and this app logs every stop and start.
type eventLog struct {
	mu     sync.Mutex
	events []event // oldest first, at most limit
	limit  int
	nextID int
}

type event struct {
	ID    int               `json:"id"`
	Time  time.Time         `json:"time"`
	Msg   string            `json:"msg"`
	Attrs map[string]string `json:"attrs"`
}

func newEventLog(limit int) *eventLog {
	return &eventLog{limit: limit, nextID: 1}
}

func (l *eventLog) add(r slog.Record) {
	e := event{Time: r.Time, Msg: r.Message, Attrs: make(map[string]string)}
	r.Attrs(func(a slog.Attr) bool {
		e.Attrs[a.Key] = a.Value.String()
		return true
	})

	l.mu.Lock()
	defer l.mu.Unlock()
	e.ID = l.nextID
	l.nextID++
	l.events = append(l.events, e)
	if len(l.events) > l.limit {
		l.events = l.events[len(l.events)-l.limit:]
	}
}

// handleList returns the events newer than ?after=ID, oldest first. The page
// passes the last ID it has, so each poll only gets what is new.
func (l *eventLog) handleList(w http.ResponseWriter, r *http.Request) {
	after, _ := strconv.Atoi(r.URL.Query().Get("after"))
	l.mu.Lock()
	out := []event{}
	for _, e := range l.events {
		if e.ID > after {
			out = append(out, e)
		}
	}
	l.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out)
}

// handler returns a slog.Handler that records Info and above here and passes
// every record on to next.
func (l *eventLog) handler(next slog.Handler) slog.Handler {
	return teeHandler{log: l, next: next}
}

type teeHandler struct {
	log  *eventLog
	next slog.Handler
}

func (h teeHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= slog.LevelInfo || h.next.Enabled(ctx, level)
}

func (h teeHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level >= slog.LevelInfo {
		h.log.add(r)
	}
	if h.next.Enabled(ctx, r.Level) {
		return h.next.Handle(ctx, r)
	}
	return nil
}

// Nothing in this codebase uses slog's With or WithGroup. If something did,
// the terminal would show those attributes but the page would not.
func (h teeHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return teeHandler{log: h.log, next: h.next.WithAttrs(attrs)}
}

func (h teeHandler) WithGroup(name string) slog.Handler {
	return teeHandler{log: h.log, next: h.next.WithGroup(name)}
}
