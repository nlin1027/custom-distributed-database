# Stage 2: log replication with a fixed leader

> This describes stage 2 as it was built. Stage 3 removed the fixed leader (`-leader`,
> `Config.Leader`): nodes now elect one, terms move forward, and a new leader starts its term
> with a no-op entry. The write path, the consistency check, `nextIndex`/`matchIndex`, and the
> commit rule below all work the same way. Next: [stage 3](03-elections.md).

**What it is:** three nodes, each with its own log, apply loop, and map. One node (node 0)
is the leader for the whole run. It sends every new log entry to the two followers over
TCP, and an entry counts as committed once a **majority** (2 of 3) has stored it. Every node
then applies committed entries to its own map, so all three maps end up identical.

**What is deliberately fake:** the leader is chosen by configuration, and the term stays
at 1 forever. There are no elections, so if the leader dies, the cluster stops taking
writes. Stage 3 fixes that. Nothing is saved to disk either (stage 5).

Previous: [stage 1](01-single-node.md).

---

## What changed since stage 1

| Stage 1 | Stage 2 |
|---------|---------|
| `consensus.Log`, one node | `raft.Raft` ([internal/raft](../internal/raft)), any number of nodes |
| Entry = `{Command}` | Entry = `{Term, Command}` |
| Commit as soon as the entry is appended | Commit once a majority has stored it |
| — | Leader: `nextIndex[]`, `matchIndex[]`, one replicator goroutine per follower |
| — | Follower: `AppendEntries` handler with the consistency check |
| — | TCP transport between nodes (`net/rpc`), behind a `Peer` interface |
| `kvserver.New()` | `kvserver.New(Config{ID, Peers, Leader})`; `Config{}` is still a single node |
| — | `GET /status` shows a node's Raft state |

What did **not** change: `Start` / `applyCh` / the applier, the kvserver's `submit` and
`applyLoop`, and the map. That was the point of shaping stage 1 like Raft.

The raft package is split by role, so you can read one side at a time:

| File | What is in it |
|------|---------------|
| [raft.go](../internal/raft/raft.go) | State (Figure 2 of the Raft paper), `New`, `Start`, the applier |
| [leader.go](../internal/raft/leader.go) | Replicators, the walk-back, the commit rule |
| [follower.go](../internal/raft/follower.go) | `AppendEntries` and the consistency check |
| [transport.go](../internal/raft/transport.go) | How nodes reach each other over TCP |

## The cluster at a glance

```
            client (curl)
                │ HTTP, port 800x ("client port")
                ▼
 ┌──────── node 0: LEADER ────────┐
 │ http → server → map            │
 │           ↕                    │
 │         raft ──────────────────┼──── AppendEntries over TCP, port 900x ("peer port")
 └────────────────────────────────┘          │                         │
                                             ▼                         ▼
                            ┌──── node 1: follower ────┐  ┌──── node 2: follower ────┐
                            │ http, server, map, raft  │  │ http, server, map, raft  │
                            └──────────────────────────┘  └──────────────────────────┘
```

Each node has **two addresses**: one for clients (HTTP) and one for other nodes (Raft RPC).
etcd does the same thing (2379 for clients, 2380 for peers). Followers still run an HTTP
server, but they answer `503 not the leader`. Stage 4 adds a hint saying where the leader is.

## The write path, step by step

Say the leader's log already has 4 entries, everyone has them, and a client sends
`PUT /kv/city` with body `Taipei`.

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Leader (node 0)
    participant F1 as Follower (node 1)
    participant F2 as Follower (node 2)

    C->>L: PUT city=Taipei
    L->>L: ① submit: encode Op
    L->>L: ② Start: append {term 1, op} at index 5
    par one replicator per follower
        L->>F1: ③ AppendEntries(prev=4/term 1, entries=[5], leaderCommit=4)
        F1->>F1: ④ consistency check passes, store entry 5
        F1-->>L: success
    and
        L->>F2: ③ AppendEntries(prev=4/term 1, entries=[5], leaderCommit=4)
        F2->>F2: ④ store entry 5
        F2-->>L: success
    end
    L->>L: ⑤ first success: leader + 1 follower = 2 of 3, commitIndex = 5
    L->>L: ⑥ applier → applyLoop → map["city"] = "Taipei"
    L-->>C: 204 No Content
    L->>F1: ⑦ next AppendEntries or heartbeat carries leaderCommit=5
    F1->>F1: apply entry 5 to its own map
    L->>F2: ⑦ leaderCommit=5
    F2->>F2: apply entry 5 to its own map
```

1. **① Encode.** The leader's `submit` turns the request into an `Op` and then into bytes,
   exactly as in stage 1.
2. **② Append** ([raft.go `Start`](../internal/raft/raft.go)). The leader appends
   `{Term: 1, Command: bytes}` at index 5, notes that it has entry 5 itself
   (`matchIndex[0] = 5`), and wakes every replicator. `Start` returns `(5, 1, true)` right
   away, and `submit` waits on `waiting[5]`.
3. **③ Send** ([leader.go `syncFollower`](../internal/raft/leader.go)). Each follower has
   its own replicator goroutine, so they send **in parallel**, and a slow follower never
   delays the others. The message says: *"after the entry at index 4, which has term 1,
   put these entries."* The lock is released before the RPC is sent.
4. **④ Check and store** ([follower.go `AppendEntries`](../internal/raft/follower.go)). The
   follower checks that it has an entry at index 4 with term 1 (the consistency check). It
   does, so it stores entry 5 and replies `Success`. It does **not** apply entry 5 yet: as
   far as it knows, only up to 4 is committed.
5. **⑤ Commit** ([leader.go `advanceCommitIndex`](../internal/raft/leader.go)). On a
   success, the leader sets that follower's `matchIndex` to 5 and counts: the leader plus
   this follower is 2 of 3, a majority, so `commitIndex = 5`. It does **not** wait for the
   second follower.
6. **⑥ Apply and answer.** The leader's applier sends entry 5 on `applyCh`, the leader's
   `applyLoop` applies it to the leader's map and wakes `submit`, and the client gets 204.
   This is all unchanged from stage 1.
7. **⑦ Followers apply.** Followers learn that 5 is committed from the `LeaderCommit` field
   of the leader's next message: the next write, or a heartbeat within 50 ms. Then their own
   appliers and apply loops put the entry into their own maps.

So "committed" is a fact about the cluster (a majority has the entry, so it can never be
lost), but each node *finds out* separately. The client's answer only waits for the leader
to apply the entry. That is why followers' maps lag slightly, and why reads must go to the
leader for now.

## What a follower does when its log doesn't match

### The consistency check

Every `AppendEntries` names the entry **just before** the new ones: `PrevLogIndex` and
`PrevLogTerm`. The follower accepts only if it has an entry at that index with that term.
Otherwise it replies `Success: false` and changes nothing.

Why checking just one entry is enough is the **Log Matching Property**: if two logs have an
entry with the same index and term, the logs are identical up to that point. It holds by
induction, because every append was itself checked against the entry before it. So one
matching entry proves the whole prefix matches.

When the check fails, the leader steps back: `nextIndex[follower]--`, and it retries with
an older `PrevLogIndex`. Eventually it reaches a point where the logs agree. Index 0 always
agrees, since it's an empty placeholder in every log. From that point the follower takes
everything.

### Case A: the follower is missing entries

Say the leader has entries 1 to 9, thinks `nextIndex` for node 2 is 10, but node 2 only has
1 to 4:

| Round | Leader sends | Follower has entry at prev? | Result |
|-------|--------------|------------------------------|--------|
| 1 | prev = 9, entries [] | no (log ends at 4) | refuse; nextIndex 10 → 9 |
| 2 | prev = 8, entries [9] | no | refuse; nextIndex → 8 |
| … | … | … | … |
| 6 | prev = 4 (term 1), entries [5..9] | **yes** | accept; matchIndex = 9 |

When does the leader guess too high like that? Today, only when a follower **lost**
entries by restarting (case B). From stage 3 on, also every time a new leader takes over: it
starts by guessing that every follower is fully up to date.

A follower that was merely **unreachable** does *not* trigger a walk-back. A failed RPC
changes nothing, so `nextIndex` stays where the last success left it. When the follower
returns, the first message already matches, and it receives all the missed entries at once.
That's `TestDisconnectedFollowerCatchesUp`.

(Real Raft implementations step back faster by having the follower say how long its log is.
Stepping back one at a time is the simple, always-correct version.)

### Case B: the follower restarted with an empty log

There's no persistence yet, so a restarted node comes back with nothing, but the leader
still has `nextIndex` = 5 for it from before. In the live demo, node 2 was killed after
acknowledging entry 4. When it came back empty, the leader sent prev = 4: refused. Then 3,
2, 1: refused. Then prev = 0, which always matches, so the leader sent the whole log. The
follower applied every entry from index 1 and rebuilt its map from scratch. This is
`TestRestartedFollowerCatchesUp`.

### Case C: the follower has *different* entries (conflict)

Suppose the follower has entries from a leader that crashed before they were committed:

```
index:      1  2  3  4  5
follower:   1  1  2  2         (3 and 4 written by an old term-2 leader)
leader:     1  1  3  3  3
```

The leader's checks at index 4 and then 3 ask for term 3, but the follower has term 2 there:
refuse both. At `prev = 2` (term 1) the logs match: accept. The follower now finds that entry 3
conflicts (term 2 vs 3). It **deletes entry 3 and everything after it**, then appends the
leader's entries 3, 4, and 5.

Deleting is safe because those entries were never committed. A committed entry is on a
majority, and stage 3's voting rule ensures any new leader has every committed entry. If the
leader ever asks a follower to overwrite a committed entry, the code panics, because that
would be a bug.

With a fixed leader, case C cannot happen for real, since everyone stays in term 1. The unit
test `TestConflictingEntriesAreReplaced` builds the situation by hand so you can see it.
It becomes real in stage 3.

### Two subtleties in the follower code

- **Don't truncate blindly.** The simple version would be "delete everything after
  `PrevLogIndex`, then append." But RPCs can arrive late: an old, delayed message could then
  erase newer entries the follower already acknowledged. So the follower skips entries it
  already has, and only deletes from the first *real* conflict.
  (`TestStaleAppendDoesNotTruncate`)
- **Commit only what was proven.** A follower sets
  `commitIndex = min(LeaderCommit, last entry in this message)`. Anything beyond that point in
  its log wasn't checked against the leader, so it might be stale. (`TestFollowerCommitIndex`)

## nextIndex and matchIndex

The leader keeps two numbers per follower. The difference is guess versus proof:

| | `nextIndex` | `matchIndex` |
|---|---|---|
| Meaning | next entry to send it | highest entry **known** to be on it |
| Starts at | leader's last index + 1 (optimistic) | 0 (proves nothing yet) |
| Follower refuses (check failed) | goes down by 1 | unchanged |
| No answer (node down) | unchanged | unchanged |
| Follower accepts | last sent + 1 | last sent |
| Used for | deciding what to send | deciding what is committed |

From the live demo, with node 2 down: `nextIndex [10,10,5]`, `matchIndex [9,9,4]`. Node 2 is
stuck at 4, but entries 5 to 9 are still committed, because nodes 0 and 1 are a majority.

## The commit rule

`advanceCommitIndex` finds the highest index `N` such that a majority of `matchIndex` values
(the leader's own included) are at least `N`, **and** the entry at `N` is from the leader's
current term. The second condition never matters while the term is fixed, but stage 3 needs
it: Figure 8 of the Raft paper shows how counting replicas of an *old* term's entry can
commit something that later gets overwritten.

## Heartbeats

Every replicator wakes up every 50 ms even when there's nothing new, and sends an
`AppendEntries` with no entries. Heartbeats do two jobs now and one more later:

1. They carry `LeaderCommit`, so followers apply new entries even when writes stop.
2. They let a returning follower catch up without waiting for the next write.
3. *(Stage 3)* They tell followers the leader is alive, so nobody starts an election.

## Transport

- `Peer` is an interface with one method today, `AppendEntries` (stage 3 adds `RequestVote`).
  Raft only talks to that interface, so the raft tests can use a fake in-process network
  (`localPeer`) that cuts a node off on command. The later fault-injection harness will grow
  from this.
- `TCPPeer` uses Go's built-in `net/rpc`. Every call has a timeout (200 ms), because a crashed
  node never answers, and without a timeout the leader would wait forever.
- `Listener.Close` cuts every open connection, so a stopped node goes silent the way a
  crashed machine would.

## Run it yourself

Three terminals:

```powershell
go run ./cmd/kvnode -id 0 -addr 127.0.0.1:8000 -peers 127.0.0.1:9000,127.0.0.1:9001,127.0.0.1:9002 -v
go run ./cmd/kvnode -id 1 -addr 127.0.0.1:8001 -peers 127.0.0.1:9000,127.0.0.1:9001,127.0.0.1:9002 -v
go run ./cmd/kvnode -id 2 -addr 127.0.0.1:8002 -peers 127.0.0.1:9000,127.0.0.1:9001,127.0.0.1:9002 -v
```

Then, from a fourth:

```powershell
curl.exe -X PUT --data-binary "Taipei" 127.0.0.1:8000/kv/city   # write to the leader
curl.exe 127.0.0.1:8001/status                                  # follower's state
curl.exe -X PUT --data-binary "x" 127.0.0.1:8001/kv/city        # 503: not the leader
```

Things to try: stop node 2 with Ctrl+C, write a few keys, and watch `matchIndex` on
`127.0.0.1:8000/status`. Then start node 2 again and watch its `-v` output replay the whole
log.

## Which test shows what

| Test | Shows |
|------|-------|
| `raft/TestConsistencyCheckRejectsMissingEntries` | Case A: refuse when the log is too short |
| `raft/TestConsistencyCheckRejectsWrongTerm` | Case C: refuse on a mismatched entry |
| `raft/TestConflictingEntriesAreReplaced` | Case C: delete the conflict, take the leader's entries |
| `raft/TestStaleAppendDoesNotTruncate` | A late, old message must not erase entries |
| `raft/TestFollowerCommitIndex` | Rule 5: commit `min(LeaderCommit, last new entry)` |
| `raft/TestDisconnectedFollowerCatchesUp` | An unreachable follower keeps its log and gets the missed entries in one go |
| `raft/TestNoCommitWithoutMajority` | The leader alone can't commit |
| `kvserver/TestClusterMapsMatch` | Write to the leader; all three maps match |
| `kvserver/TestWritesCommitWithOneFollowerDown` | 2 of 3 is enough |
| `kvserver/TestRestartedFollowerCatchesUp` | Case B: the walk-back, then the empty node gets the whole log |
| `kvserver/TestNoCommitWithoutMajority` | A timed-out write still commits later |
| `kvserver/TestFollowerRejectsRequests` | Only the leader takes client requests |

## Known gaps (on purpose)

| Gap | What goes wrong today | Fixed in |
|-----|-----------------------|----------|
| Fixed leader | Leader dies → no more writes, ever | 3 (elections) |
| No persistence | A restarted node comes back empty. Worse, the leader still believes that node holds entries it lost, so a committed entry might end up on only one machine. Raft's rule "write to disk before replying" exists exactly to prevent this. | 5 |
| No leader hint | A client that asks a follower just gets 503 | 4 |
| Timeouts | A timed-out write may still commit; a blind retry could apply it twice | 5 (request IDs) |
| Log never shrinks | Memory grows forever; a restarted node replays everything | snapshots |
| Slow walk-back | One round trip per missing entry | an optimization, when it matters |

## What stage 3 changes

| Today | Stage 3 |
|-------|---------|
| Term fixed at 1 | Terms increase with every election |
| Leader chosen by `-leader` | Followers whose election timer runs out become candidates and ask for votes (`RequestVote`) |
| Heartbeats carry `LeaderCommit` | ...and also reset followers' election timers |
| `reply.Term > currentTerm` can't happen | It means a newer leader exists: step down to follower |
| Case C is only a unit test | Real: a new leader overwrites a crashed leader's uncommitted entries |
| `submit` checks only the index | It must also check the term, since a different command can land at its index |

## Check your understanding

1. In a 3-node cluster, the leader gets a success from node 1 but node 2 never answers. Is
   the entry committed? What about in a 5-node cluster with one success?
2. Why does the follower apply entry 5 *later* than the leader? What tells it that it may?
3. Why is checking only `PrevLogIndex`/`PrevLogTerm` enough to know the whole log prefix
   matches?
4. A follower was down for 10 entries. Walk through what `nextIndex` and `matchIndex` do
   when it returns.
5. Why must a follower not simply delete everything after `PrevLogIndex` before appending?
6. Why does the leader never hold `rf.mu` while an RPC is in flight?
7. With both followers down, a client's `PUT` times out. Has the write failed? What happens
   when one follower returns?
8. Without persistence, describe a sequence of crashes that loses a committed write.
