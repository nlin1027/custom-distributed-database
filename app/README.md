# Dashboard

A web page that shows the whole cluster live and lets you poke it: send requests to any node,
crash nodes, and restart them.

```
go run ./app
```

Then open http://127.0.0.1:7070. Flags: `-n 5` for a 5-node cluster, `-addr` for a different
port.

## What you are looking at

The app runs a real cluster inside one process: `-n` `kvserver.Server`s, the same code the
`kvnode` binary runs, talking Raft to each other over real TCP sockets on 127.0.0.1. The page
asks the app for every node's state 5 times a second.

| Part of the page | What it shows |
|---|---|
| Node cards | Role, term, who it voted for, who it thinks leads, and its log / commit / apply indexes. Followers show their **election timer** draining. The leader shows, for each follower, `matchIndex` ("has up to") and `nextIndex` ("next"). |
| Logs | One row per node, one column per log index. Each cell is one entry: its term (big number, and the color) and its command. Solid = committed on that node; faded and dashed = in its log but not committed yet. Hover a cell for details. |
| Send a request | Sends GET / PUT / DELETE to the leader or to a node you pick, through that node's real HTTP handler, so you get the same status codes a `kvnode` client gets. Each answer says what it means. |
| Maps | What each node's apply loop has built from its committed entries. |
| Events | Every election started, won, and stepped down from, as Raft logs them, plus your stops and starts. |

**Stop** crashes a node: it goes silent, and everything it had in memory is gone. **Start**
brings it back the way a restart works before stage 5: an empty log, an empty map, term 0.

## Things to try

Each one shows something from [docs/03-elections.md](../docs/03-elections.md).

1. **Heartbeats hold off elections.** Watch the followers' timer bars. They never run out: every
   heartbeat resets them, each time to a new random length.

2. **Kill the leader.** Click *Stop the leader*. The followers' bars now drain all the way. The
   first one to empty starts an election (Events), usually wins it, and becomes leader of a new
   term. In Logs, the new term has a new color, and its first entry is the new leader's no-op.
   Every key is still in the Maps.

3. **The old leader comes back empty.** Start the node you stopped. It comes back in term 0 with
   nothing, hears a heartbeat from the new leader, and follows it. The leader's "next" for it
   walks back to 1, and its row in Logs fills up with the whole log again.

4. **A timeout is not a failure.** Stop both followers, so the leader is alone. Send a PUT. Its
   entry appears in the leader's log, faded: it is not committed. After 3 s the request times
   out. Now start one follower. The entry turns solid, and the key shows up in the Maps. The
   write the client was told "timed out" happened after all. (Stage 5's request IDs are what make
   retrying after a timeout safe.)

5. **Only the leader takes requests.** Set *To* to a follower and send anything: `503 not the
   leader`.

6. **A stale log cannot win.** Stop one follower (say node 2). Write a few keys. Stop the leader.
   Start node 2. The two running nodes are node 2 (empty log) and the other follower (all the
   data). Watch Events: node 2 may start elections, but it never wins. The other node refuses to
   vote for a log that is behind its own. Only the node with the data becomes leader, and then
   node 2 catches up from it.

7. **Many writes at once.** *Write 5 keys at once* sends 5 PUTs in parallel. They get consecutive
   indexes in the leader's log, in whatever order they arrived.

8. **No majority, no leader.** In a 3-node cluster, stop two nodes, one of them the leader. The
   last one keeps timing out and starting elections in higher and higher terms, and never wins:
   1 vote out of 3 is not a majority.

## How it works

| File | What it does |
|---|---|
| `main.go` | Flags, the routes, and serving the page (built into the binary with `go:embed`). |
| `cluster.go` | Starts and stops the in-process nodes and answers the page's API (below). |
| `events.go` | A `slog` handler that keeps recent Info messages, which is how the page sees elections. |
| `static/` | The page: `index.html`, `style.css`, `app.js`. Plain JavaScript, no build step. |

The page's API:

| Route | What it does |
|---|---|
| `GET /api/cluster` | Every node: `kvserver.Debug()` (Raft status, whole log, map), or "stopped" |
| `POST /api/nodes/{id}/stop`, `POST /api/nodes/{id}/start` | Crash or restart a node |
| `GET/PUT/DELETE /api/nodes/{id}/kv/{key}` | Passed to that node's real handler as `/kv/{key}`, with a 3 s timeout |
| `GET /api/events?after=ID` | Election events newer than ID |

The dashboard needed three small read-only additions to the database itself:

- `raft.Status` gained `ElectionTimerMs`, the time left on the election timer.
- `(*raft.Raft).Log()` returns a copy of the log.
- `(*kvserver.Server).Debug()` puts status, log, and map together (`internal/kvserver/debug.go`).

## Limits

- **Stop is a crash, not a network partition.** You cannot cut a node off while it keeps running,
  so you can't create, say, an old leader that still thinks it leads. That needs a fake network
  between the nodes, which the testing-harness stage adds. (The raft package's own tests already
  do it: `internal/raft/testcluster_test.go`.)
- **The timer bars are samples.** The page polls every 200 ms, but heartbeats come every 50 ms. So
  while a leader is alive, a bar drains between polls and jumps back up at the next one. Once the
  leader is gone the drain is real.
- **The Logs grid shows the newest 24 indexes.**
- **A double vote can crash the app.** Nothing is saved to disk until stage 5, so a node that
  restarts forgets whom it voted for, and in theory it could vote twice in one term. Two leaders
  in one term make Raft panic on purpose (`internal/raft/follower.go`), which would take the whole
  app down. It is very unlikely here, because a candidate asks for votes only once per term, but
  if the app ever exits with `both leader of term`, that is what happened.
