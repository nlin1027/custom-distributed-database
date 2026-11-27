# Stage 1: single node

> This describes stage 1 as it was built. In stage 2, `consensus.Log` grew into `raft.Raft`
> ([raft/raft.go](../internal/raft/raft.go)). `Start`, `applyCh`, the applier, `commitIndex`
> and `lastApplied` all work the same way there. Next: [stage 2](02-log-replication.md).

**What it is:** one process that serves Get, Put, and Delete. Every request goes into a log,
a single apply loop applies the log to a map, and the request returns once its entry has been
applied.

**Why it is built this way:** this is the shape of every Raft-based key-value store (etcd,
CockroachDB, TiKV, the MIT 6.5840 labs). Raft only changes *when an entry counts as
committed*: right away here, and once a majority has it later. The KV service above it should
barely change.

---

## The three pieces

| Piece | File | Job | Owns |
|-------|------|-----|------|
| **Log** | `consensus/log.go` (now [raft/raft.go](../internal/raft/raft.go)) | Gives each command a position (index) and hands out committed commands in order | `entries[]`, `commitIndex`, `lastApplied` |
| **Apply loop** | [kvserver/server.go](../internal/kvserver/server.go) `applyLoop` | Reads committed entries one at a time and applies each to the map | `lastApplied`, the waiters |
| **Map** | [storage/memstore.go](../internal/storage/memstore.go) | Holds the current value of every key | `map[string]string` |

A **node** is one machine (one `kvnode` process) running all three pieces. Once there is
replication, every node has its own log, apply loop, and map, and only the logs talk to each
other.

The service layer (`kvserver`) ties them together: `Get`/`Put`/`Delete` call `submit`, which
puts an `Op` into the log and waits for the apply loop to report back.

## Lifecycle of one request

`PUT /kv/city` with body `Taipei`, when it becomes log index 7:

```mermaid
sequenceDiagram
    participant C as Client (HTTP)
    participant S as kvserver.submit
    participant L as consensus.Log
    participant A as applier goroutine
    participant AL as kvserver.applyLoop
    participant M as MemStore (map)

    C->>S: Put("city", "Taipei")
    S->>S: encode Op{put, city, Taipei} as JSON bytes
    S->>L: Start(bytes)
    L->>L: append at index 7, commitIndex = 7
    L-->>S: index 7, isLeader = true
    S->>S: waiting[7] = ch, then block on ch
    L->>A: cond.Signal()
    A->>AL: applyCh <- {Index 7, bytes}
    AL->>AL: decode Op, check 7 == lastApplied + 1
    AL->>M: Put("city", "Taipei")
    AL->>S: waiting[7] <- result
    S-->>C: 204 No Content
```

Two goroutines run all the time, besides the ones handling requests:

1. **The applier** (in `consensus`) moves entries from "committed" to "sent on `applyCh`",
   in index order.
2. **The apply loop** (in `kvserver`) takes entries from `applyCh` and applies them to the map.

## Invariants (rules that must always hold)

1. **Only the apply loop touches the map.** Request handlers never read or write it directly.
   `MemStore` has no lock because it never needs one.
2. **Entries are applied in index order, with no gaps and no repeats.** `applyLoop` panics if
   it ever sees index `n` right after anything other than `n-1`.
3. **`apply` is deterministic.** Same map plus same `Op` gives the same result. No clocks, no
   random numbers, no iterating over a Go map (its order is randomized).
4. **`lastApplied <= commitIndex <= last log index`**, inside `consensus.Log`.

Invariants 1 to 3 together mean: *the map is a pure function of the log.* Two machines with
the same log end up with the same map. Raft's whole job is to give every machine the same log.

## Design decisions, and why

**The log stores opaque bytes (`[]byte`), not `Op`.**
The consensus layer should not know what a key-value operation is. Raft only orders and
replicates bytes. This also means writing the log to disk, or sending it over the network,
needs no changes to `consensus`.

**`Start` returns `(index, isLeader)` even though a single node is always leader.**
That is Raft's signature. When Raft replaces `consensus.Log`, a follower returns
`isLeader = false` and `kvserver` already turns that into `ErrNotLeader`.

**A separate applier goroutine instead of sending on `applyCh` inside `Start`.**
If `Start` sent directly, two clients calling `Start` at once could get indexes 5 and 6 but
send 6 before 5. With exactly one goroutine sending, order is guaranteed. `Start` also never
blocks on a slow consumer.

**`commitIndex` and `lastApplied` are separate fields.**
They are always equal-ish here, but in Raft an entry can sit in the log, uncommitted, until a
majority has it. Keeping both fields now makes that difference visible.

**Index 0 is a placeholder.** The Raft paper numbers entries from 1, and an empty "entry 0"
makes Raft's consistency check (`prevLogIndex`) simpler later.

**`submit` holds `s.mu` while calling `Start` and registering the waiter.**
Without the lock, the apply loop could apply index 7 *before* `waiting[7]` exists, and the
result would be dropped, so the client would wait forever. The apply loop also takes `s.mu`,
so it cannot get ahead of the registration.

**Each waiter channel has a buffer of 1.** The apply loop must never block on a slow or
departed client. With one slot, the send always succeeds immediately.

**Reads (`Get`) go through the log too.**
It costs a log entry per read, but it is the simplest way to get linearizable reads: the read
is ordered after every write that finished before it. With Raft, this stops a leader that has
been partitioned away (and does not know it is no longer leader) from serving old data.
Faster read paths (ReadIndex, leader leases) are an optimization for later.

**A timeout does not mean "did not happen".**
If a client's context expires, `submit` stops waiting, but the `Op` is already in the log and
will still be applied. So a timed-out `Put` might have succeeded. Retrying is only safe once
stage 5 adds client IDs and request IDs (duplicate detection).

## What is deliberately missing

| Missing | Consequence today | Which stage fixes it |
|---------|-------------------|----------------------|
| Replication | One crash = total outage | 2 (log replication) and 3 (elections) |
| Duplicate detection | A retried Put could be applied twice | 5 |
| Persistence | Restarting the process loses everything | 5 (the log is the write-ahead log) |
| Log compaction | The log grows forever in memory | snapshots, after the test harness |
| Range scans | The map has no order | upgrade storage to an ordered structure |

A note on persistence: the design lists "storage engine with a write-ahead log". In a Raft
system **the Raft log already is the write-ahead log**. Every change is in the log before it
reaches the map, so on restart you replay the log (or load a snapshot, then replay the rest).
The map itself does not need its own separate WAL.

## What changes when Raft arrives

| Today (`consensus.Log`, one node) | With Raft |
|----------------------|-----------|
| `Start` commits immediately | `Start` appends locally, then sends `AppendEntries` to followers; commits once a majority has it |
| Always leader | Leader election with terms and randomized timeouts; followers return `isLeader = false` |
| `entry{Command}` | `entry{Term, Command}` |
| Waiter only checks the index | Waiter must also check the term: after a leader change, a *different* command may be committed at the same index |
| In-memory log | Term, vote, and log written to disk before replying to any RPC |

`kvserver.applyLoop` and `storage.MemStore` stay essentially the same.

## Check your understanding

Try answering before looking at the code.

1. Why is `MemStore` safe without a mutex, even with many concurrent HTTP requests?
2. What would break if `submit` registered `waiting[index]` *after* releasing `s.mu`?
3. Why is there one applier goroutine instead of each `Start` call sending on `applyCh` itself?
4. A client's `Put` times out. Did the write happen? What would you need to make retrying safe?
5. Why does `Get` go through the log when it does not change anything?
6. Why can `apply` not use `time.Now()` or iterate over a map?
7. With Raft, `commitIndex` and `lastApplied` can differ by a lot. When, and why?
8. The process crashes after `Start` returned index 7 but before the apply loop applied it.
   What does the client see? What will it see once the log is persisted?
