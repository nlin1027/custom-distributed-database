# Stage 3: leader election

**What it is:** the same three nodes as stage 2, but nobody is told who leads. Every node
starts as a follower. A follower that hears nothing from a leader for a random 300–600 ms
becomes a **candidate**, moves to a new **term**, and asks the others for their votes. Votes
from a majority make it leader of that term, and its heartbeats keep everyone else's timers
from running out. Kill the leader and its heartbeats stop, a follower's timer runs out, and
the cluster elects a new leader by itself. Every committed write survives.

**What is deliberately missing:** the term, the vote, and the log are still only in memory
(stage 5 writes them to disk), so a node that restarts comes back blank. That is safe only as
long as restarts are rare and well spaced, and the gaps table at the end shows exactly how it
breaks. Clients still have to find the leader themselves (stage 4).

Previous: [stage 2](02-log-replication.md).

---

## What changed since stage 2

| Stage 2 | Stage 3 |
|---------|---------|
| Leader set by `-leader` / `Config.Leader` | Elected. `Config` is just `{ID, Peers}` |
| Roles: follower, leader | Follower, **candidate**, leader |
| Term fixed at 1 | Starts at 0, goes up with every election |
| — | New state: `votedFor`, `electionDeadline` |
| `Peer` has `AppendEntries` | ...and `RequestVote` |
| Heartbeats carry `LeaderCommit` | ...and reset each follower's election timer |
| `reply.Term > currentTerm` ignored | Step down to follower |
| Replicators run forever | One set per term; they exit when the node steps down |
| — | A new leader appends a **no-op** entry first |
| `ApplyMsg{Index, Command}` | `ApplyMsg{Index, Term, Command}` |
| `submit` waits for its index | ...and checks the term there; new `ErrLeaderChanged` |
| Test network cuts leader → node | Cuts a node off in both directions (a real partition) |

What did **not** change: the consistency check, `nextIndex`/`matchIndex`, the commit rule, the
applier, the apply loop, and the map. Elections only decide *who* runs stage 2's replication.

| File | What is in it |
|------|---------------|
| [raft.go](../internal/raft/raft.go) | State, `New`, `Start`, the applier |
| [election.go](../internal/raft/election.go) | **New.** The election timer, `startElection`, `RequestVote`, `becomeFollower` |
| [leader.go](../internal/raft/leader.go) | `becomeLeader` (+ the no-op), replicators, the commit rule |
| [follower.go](../internal/raft/follower.go) | `AppendEntries`, now also resetting the timer and stepping candidates down |
| [transport.go](../internal/raft/transport.go) | `RequestVote` over TCP |
| [kvserver/server.go](../internal/kvserver/server.go) | The term check in `applyLoop`, no-op handling |

## The three roles

```mermaid
stateDiagram-v2
    [*] --> Follower: start, term 0
    Follower --> Candidate: election timer runs out
    Candidate --> Candidate: timer runs out again (split vote), new term
    Candidate --> Leader: votes from a majority
    Candidate --> Follower: hears the leader of its term, or sees a newer term
    Leader --> Follower: sees a newer term
```

There is no arrow from Leader back to Candidate. A leader never times out. The only thing
that ends its reign is learning about a newer term.

## What a term does

A term is a number that only goes up. Each term starts with an election and has **at most one
leader**. Every RPC, request and reply alike, carries the sender's term. That gives every node
a way to notice it is out of date without any clocks:

| A node sees... | It does |
|----------------|---------|
| A **newer** term, in any request or reply | Adopts that term, clears its vote, becomes a follower (`becomeFollower`) |
| An **older** term in a request | Refuses it, and replies with its own newer term |
| Its **own** term in an AppendEntries | Accepts the sender as leader. A candidate here gives up: someone else won |

The second row is how a stale leader finds out it was replaced. Say node 0 led term 2, got
cut off, and nodes 1 and 2 elected node 1 in term 3. When node 0 comes back, its next heartbeat
says "term 2". Node 2 refuses and replies "term 3". Node 0 sees the newer term and steps down.
Nobody had to tell it about the election.

Terms also tag every log entry, and that is what stage 2's consistency check compares. An index
alone doesn't name an entry, since two leaders could each have written something at index 7.
An **(index, term)** pair does, because a term has one leader and that leader writes each index
once.

## An election, step by step

The leader (node 0) is killed. Nodes 1 and 2 are followers in term 1, with identical logs
ending at index 9.

```mermaid
sequenceDiagram
    participant N0 as Node 0 (dead)
    participant N1 as Node 1
    participant N2 as Node 2

    Note over N1,N2: heartbeats stop arriving
    Note over N2: ① timer runs out first (picked 340 ms)
    N2->>N2: ② term 1 → 2, vote for self, new random timer
    N2-xN0: ③ RequestVote(term 2, last entry 9 / term 1)
    N2->>N1: ③ RequestVote(term 2, last entry 9 / term 1)
    N1->>N1: ④ newer term: adopt 2, clear vote<br/>log check: candidate is up to date<br/>vote for node 2, reset timer
    N1-->>N2: VoteGranted
    N2->>N2: ⑤ 2 of 3 votes: leader of term 2<br/>append no-op at index 10
    N2->>N1: ⑥ AppendEntries(term 2, entries=[no-op 10])
    N1->>N1: reset timer, leader = 2, store entry 10
    N1-->>N2: success
    N2->>N2: ⑦ entry 10 on a majority: commitIndex = 10
```

1. **① Timeout** ([election.go `electionTicker`](../internal/raft/election.go)). Each follower
   sleeps until its `electionDeadline`. Heartbeats keep pushing the deadline later, so while the
   leader lives, the ticker wakes up, sees the deadline has moved, and goes back to sleep. Once
   heartbeats stop, the earliest deadline wins.
2. **② Become a candidate** (`startElection`). Increment the term, vote for yourself, forget
   who the leader was, and pick a **new** random timeout. If this election goes nowhere, the node
   tries again later in yet another term.
3. **③ Ask for votes**, in parallel, one goroutine per node, without holding the lock. The
   request carries the candidate's term and a summary of its log: the index and term of its last
   entry. Node 0 never answers, and the RPC timeout turns that into "no vote".
4. **④ Vote** (`RequestVote`). Node 1 sees term 2 > 1, so it moves to term 2 with a fresh vote.
   It hasn't voted in term 2 yet, and the candidate's log is at least as up-to-date as its own,
   so it votes yes. Voting also resets its own timer, which gives the candidate time to win
   before node 1 starts competing.
5. **⑤ Win.** Votes are counted as replies arrive. The moment one reaches a majority (its own
   plus node 1's = 2 of 3), node 2 calls `becomeLeader`: fresh `nextIndex`/`matchIndex`, one
   replicator per follower, and a no-op entry (see [below](#the-no-op-and-the-commit-rule)).
6. **⑥ Announce.** The no-op goes out immediately as the first AppendEntries. Node 1 accepts it
   (term 2 is its term), records node 2 as leader, and resets its timer. From then on the 50 ms
   heartbeats keep it that way.
7. **⑦ Commit.** Once the no-op is on a majority it is committed, and so is everything before
   it, including entries from node 0's term that node 1 hadn't yet heard were committed.

Late votes are harmless. A reply that arrives after the node already won, lost, or moved to a
newer term fails the check `rf.role != Candidate || rf.currentTerm != term` and is ignored.

## Why the timers are randomized

Suppose every node waited exactly 300 ms. The leader dies, and nodes 1 and 2 both time out at
the same instant. Both become candidates in term 2 and vote for themselves. Each asks the
other, and each refuses, because it already voted (for itself) in term 2. Neither has a
majority. That's a **split vote**. Both time out again together, try term 3, split again, and so
on forever. The cluster never gets a leader, even though two of three nodes are perfectly
healthy.

With a random timeout per node, per reset, one of them almost always fires well before the
other: say node 2 picks 340 ms and node 1 picks 520 ms. Node 2's request reaches node 1 within
a millisecond, node 1 votes for it and resets its own timer, and the election is over long
before node 1 would have fired. If two timers do land close together and the vote splits, both
candidates pick *new* random timeouts for the retry, so a second split in a row is much less
likely still.

The paper's timing rule, with our numbers:

```
broadcast time  ≪  election timeout  ≪  time between failures
  < 1 ms (localhost)    300–600 ms             minutes to months
```

- **Heartbeat (50 ms) ≪ timeout.** Six or more heartbeats fit in the shortest timeout, so a few
  late or lost ones don't start an election against a healthy leader.
- **Timeout ≪ failures.** The cluster is leaderless for about one timeout after a crash. That's
  the price of using timeouts to detect failure.
- The range is 300 ms wide so that timers usually land far apart. The paper's example range is
  150–300 ms. Ours is higher to leave room for the 200 ms RPC timeout and for slow test
  machines.

### What resets the timer, and what doesn't

Exactly three things reset it: an AppendEntries from the leader of the **current** term, granting
a vote, and starting an election. Two things deliberately do **not**:

- **An AppendEntries from an old leader.** A stale leader is not a sign that a live leader
  exists. (`TestHeartbeatResetsElectionTimer`)
- **Merely seeing a newer term**, for example from a vote request we refuse. Suppose a node with
  a stale log keeps campaigning. It can never win. But if its requests reset everyone's timers,
  the nodes that *could* win would keep getting pushed back, and the cluster could stay
  leaderless for a long time.

One extra case: a leader that steps down resets its timer. Leaders never reset it while they
lead, so it is long expired, and without the reset the ex-leader would immediately start an
election against whoever replaced it.

## Why a candidate with a stale log loses

The voting rule, in `candidateIsUpToDate`: a voter only votes for a candidate whose log is
**at least as up-to-date** as its own. Compare the **last entries' terms** first. If they differ,
the higher term wins. If they are equal, the **longer** log wins.

### Why the rule exists

Node 2 was cut off while nodes 0 and 1 committed entries 1–5. Then node 0 dies and node 2 comes
back. Only nodes 1 and 2 are left, so a leader needs both votes.

- If node 2 could win, it would be a leader without entries 1–5. Its AppendEntries would make
  node 1 delete them (stage 2's case C), and **committed writes would be gone**.
- With the rule, node 1 refuses to vote for node 2, so node 2 can never get 2 votes. Node 2 does
  vote for node 1, so node 1 wins and sends node 2 what it missed.

That is `TestStaleLogCandidateLoses`. It doesn't matter who times out first: node 2 can run
elections forever and still lose every one.

### Why it works in general

1. A committed entry is stored on a **majority** of nodes.
2. A winner got votes from a **majority** of nodes.
3. Any two majorities of the same cluster share at least one node.
4. That shared node has the entry, and it only voted for a candidate at least as up-to-date as
   itself, so the winner has the entry too. (Section 5.4.3 of the paper proves this last step.)

So **every leader has every committed entry**. The paper calls this the Leader Completeness
property. It is why a leader may overwrite followers' logs without ever destroying committed
data.

### Why the last term, not just the length?

Because a longer log can be the *wrong* one. Picture a leader of term 2 that was cut off and kept
accepting writes: it has 20 entries, all from term 2, none committed. Meanwhile the rest elected
a term-3 leader and committed 12 entries. The 20-entry log is stale: its tail never committed and
will be thrown away. The last term tells you who heard from the most recent leader. The length
only breaks ties between logs that both end in the same term.

| Voter's log ends at | Candidate's log ends at | Vote? |
|---------------------|-------------------------|-------|
| index 3, term 2 | index 10, term 1 | No: older last term, even though it's longer |
| index 3, term 2 | index 2, term 2 | No: same last term, shorter |
| index 3, term 2 | index 3, term 2 | Yes: identical |
| index 3, term 2 | index 5, term 2 | Yes: same last term, longer |
| index 3, term 2 | index 1, term 3 | Yes: newer last term, even though it's shorter |

These rows are `TestStaleLogLosesVote`.

### One vote per term

The other half of `RequestVote`: each node gives out **one** vote per term (`votedFor`). That
makes two leaders in one term impossible. Both would need a majority, two majorities share a
node, and that node would have to have voted twice. The code even asserts it: if a leader gets
an AppendEntries from another leader of its own term, it panics.

Voting again for the *same* candidate is allowed. Its first request, or our first reply, may
have been lost, and it is asking again. (`TestOneVotePerTerm`)

## The no-op and the commit rule

Stage 2 introduced a commit rule that didn't matter yet: **a leader only counts replicas of
entries from its own term**. With elections it matters. Figure 8 of the paper shows what goes
wrong without it, with 5 nodes:

| Step | What happens | Logs at index 2 |
|------|--------------|-----------------|
| a | S1 leads term 2, writes X at index 2, gets it only to S2, crashes | S1: X(2), S2: X(2) |
| b | S5 wins term 3 (votes from S3, S4, S5), writes Y at index 2, crashes before sending it | S5: Y(3) |
| c | S1 restarts, wins term 4, and finishes sending X(2) to S3. X(2) is now on S1, S2, S3: a majority | S1–S3: X(2), S5: Y(3) |
| d | **If S1 called X committed** and then crashed, S5 could win term 5. Its last term, 3, beats the 2 on S2, S3, S4. Then it overwrites X with Y everywhere | everyone: Y(3) |

A "committed" entry would be lost. Being on a majority is not enough for an entry from an old
term, because a node with a *newer* last term can still win. The fix: in step c, S1 commits
nothing until an entry from **its own term 4** is on a majority. Once that's true, S1–S3 all end
in term 4, S5 can't beat that, and X is safe. Committing the term-4 entry commits X along with
it. (`TestLeaderOnlyCommitsEntriesFromItsOwnTerm`)

The catch: if no client writes arrive, the leader never has an own-term entry, so leftover entries
from earlier terms would stay uncommitted indefinitely. Hence the **no-op**: `becomeLeader`
appends an empty entry the moment it wins. It does three jobs:

1. **Commits the leftovers right away.** `TestNoCommitWithoutMajority` (raft) shows it: an entry
   the old leader couldn't commit gets committed by the *next* term's no-op, with no new client
   write.
2. **Announces the new leader.** It goes out as the first heartbeat, before the other nodes'
   timers can run out.
3. **Makes fast reads possible (stage 5).** A leader can't trust its `commitIndex` until it has
   committed something from its own term.

The no-op flows through `applyCh` like any entry, with an empty `Command`. `kvserver` skips it but
still counts the index. That's why `TestEveryRequestIsALogEntry` now expects 5 entries for 4
requests.

## The service: whose entry is at my index?

In stage 2, `submit` waited for its index and took whatever got applied there. With leader
changes, that's wrong:

1. Node 0 leads term 2. A client's `PUT x=1` becomes index 7 (term 2).
2. Node 0 is cut off before index 7 reaches anyone.
3. Node 1 wins term 3 and commits a *different* entry at index 7.
4. Node 0 comes back, its index 7 is replaced, and the apply loop applies node 1's entry 7.

If `submit` only matched on the index, the client would get "success" for a write that never
happened. So `Start` returns the term too, and `ApplyMsg` carries the term of the entry that
actually committed. `applyLoop` compares them. The same (index, term) means the same entry, and
the client gets its result. A different term means the client's entry is gone for good: an
index holds one committed entry, forever. That client gets **`ErrLeaderChanged`**.
(`raft/TestDeposedLeaderEntriesAreOverwritten` makes this happen for real;
`kvserver/TestOverwrittenEntryFailsWithLeaderChanged` checks the apply loop's reaction.)

What each answer tells a client, which is exactly what stage 4's client library needs:

| Client gets | Did the write happen? | Safe to retry? |
|-------------|-----------------------|----------------|
| Success | Yes | — |
| `ErrNotLeader` | No: it was never put in a log | Yes, on another node |
| `ErrLeaderChanged` | No: its entry was overwritten | Yes |
| Timeout | **Unknown**: it may still commit | Not yet: stage 5's request IDs make it safe |

(Rarely, one node can have *two* requests waiting on the same index: it led, lost leadership,
had its log cut back, led again, and reused the index. `waiting` holds a list per index, and the
term check sorts them out.)

## Leader-side changes

- **Replicators belong to one term.** `replicator(peer, term, ...)` exits as soon as the node is
  no longer leader of *that* term (`isLeaderOf`). Without the term, a replicator left over from
  an old reign could wake up after the node won again and start sending with the new term, next
  to the new replicator for that peer.
- **Step down on a newer term.** If an AppendEntries reply carries a newer term, the leader calls
  `becomeFollower`. Its leader state (`nextIndex`, `matchIndex`) is dropped, and the replicators
  see it and exit.
- **A cut-off leader doesn't know.** Nothing in plain Raft tells a leader it lost its majority.
  It keeps saying "I'm leader" and accepting writes that can never commit until it hears a newer
  term. (`TestReElectionAfterLeaderDisconnect` asserts exactly this.) Reads are still safe,
  because a read is a log entry too and can't commit without a majority.

## The test network: real partitions

`localPeer` now knows both ends, `from` and `to`, and fails if **either** is disconnected. A
disconnected node is fully cut off: it can't hear heartbeats (so it starts elections nobody
hears) and can't reach anyone (so, if it was leader, it carries on alone). That is how the
tests build the scenarios the design doc calls out: the leader that still thinks it leads, the
follower that rejoins after missing writes. The fault-injection harness (message delay, drops,
reordering) will be built on this.

Unit tests use `newRaft`, which builds a node without starting its timer, so they can call
`RequestVote` and `AppendEntries` by hand without an election going off mid-test.

## Run it yourself

Three terminals:

```powershell
go run ./cmd/kvnode -id 0 -addr 127.0.0.1:8000 -peers 127.0.0.1:9000,127.0.0.1:9001,127.0.0.1:9002
go run ./cmd/kvnode -id 1 -addr 127.0.0.1:8001 -peers 127.0.0.1:9000,127.0.0.1:9001,127.0.0.1:9002
go run ./cmd/kvnode -id 2 -addr 127.0.0.1:8002 -peers 127.0.0.1:9000,127.0.0.1:9001,127.0.0.1:9002
```

Within about half a second, one node logs `starting election` and then `won election`. Find out
which one:

```powershell
curl.exe 127.0.0.1:8001/status
```

`"leader"` is the leader's ID, and `"term"` and `"votedFor"` show the election. Write through
the leader, then press Ctrl+C on it and watch the other two terminals: one logs `starting
election` with the next term, then `won election`. Read your key back through the new leader.
Then restart the old one and see its `/status` come back as a follower of the new leader.

### From a live run

Three real `kvnode` processes over TCP. The leader was killed with `kill -9`, so it got no
graceful shutdown.

```
first leader: node 1, term 1
  node 0: role follower, term 1, votedFor 1, leader 1
  node 2: role follower, term 1, votedFor 1, leader 1
wrote 5 keys through node 1
killed node 1 (term 1)
new leader: node 2, term 2, 722 ms after the kill
  GET a..e on node 2 -> value-a .. value-e        (all 5 survived)
old leader restarted: role follower, term 2, votedFor -1, leader 2, lastLogIndex 13
```

The node logs only show the elections:

```
INFO raft: starting election node=1 term=1
INFO raft: won election node=1 term=1
INFO raft: starting election node=2 term=2
INFO raft: won election node=2 term=2
```

Things to notice:

- **722 ms** is roughly the last heartbeat (up to 50 ms before the kill), plus node 2's random
  timeout (300–600 ms), plus one vote round trip, plus the demo script's polling. Failover takes
  about one election timeout. That's the main cost of detecting failure by timeout.
- Both followers say `votedFor: 1` in term 1: that's the election that made node 1 leader.
- The restarted node came back blank (term 0, empty log). The new leader's heartbeat moved it to
  term 2, and the walk-back sent it all 13 entries. It shows `votedFor: -1` because it never
  voted in term 2. It just learned that term existed.
- Index 13 = 1 no-op (term 1) + 5 PUTs + 1 no-op (term 2) + 5 GETs + 1 PUT. Two leaders, two
  no-ops.

## Which test shows what

| Test | Shows |
|------|-------|
| `raft/TestInitialElection` | One leader emerges; heartbeats keep it there with no further elections |
| `raft/TestReElectionAfterLeaderDisconnect` | Cut off the leader → new leader in a newer term; the old one still thinks it leads, then steps down when it's back |
| `raft/TestNoLeaderWithoutMajority` | One node of three never wins, however many elections it runs |
| `raft/TestStaleLogCandidateLoses` | The node missing committed entries can't win; the up-to-date one does |
| `raft/TestDeposedLeaderEntriesAreOverwritten` | A cut-off leader's uncommitted entries are replaced; its index now holds a newer term's entry |
| `raft/TestDisconnectedFollowerCatchesUp` | A rejoining follower's high term deposes the leader (the Pre-Vote problem), yet nothing is lost |
| `raft/TestNoCommitWithoutMajority` | An old-term entry gets committed by the next leader's no-op |
| `raft/TestOneVotePerTerm` | One vote per term; repeating it for the same candidate is fine |
| `raft/TestStaleLogLosesVote` | The up-to-date comparison, case by case |
| `raft/TestVoteRejectsOlderTerm` | Old candidates are refused and told the newer term |
| `raft/TestNewerTermMakesLeaderStepDown` | A newer term deposes a leader, even from a candidate it refuses |
| `raft/TestLeaderOnlyCommitsEntriesFromItsOwnTerm` | The Figure 8 rule, and how an own-term entry commits the old ones |
| `raft/TestHeartbeatResetsElectionTimer` | The current leader resets the timer; an old leader doesn't |
| `raft/TestCandidateStepsDownForLeaderOfSameTerm` | A candidate that hears the winner gives up |
| `kvserver/TestLeaderFailover` | **The stage 3 test**: kill the leader, a new one emerges in a newer term, every write is still there, and the old one rejoins as a follower |
| `kvserver/TestRepeatedFailovers` | Three kill-and-restart rounds in a row; nothing lost |
| `kvserver/TestOverwrittenEntryFailsWithLeaderChanged` | The term check in the apply loop |
| `kvserver/TestEveryRequestIsALogEntry` | The no-op takes index 1 |

## Known gaps (on purpose)

| Gap | What goes wrong today | Fixed in |
|-----|-----------------------|----------|
| No persistence | A node that restarts forgets its term and its vote. Example: node 2 votes for node 0 in term 5, crashes, restarts in term 0, and then votes for node 1 in term 5. Two leaders in one term, and the panic in `AppendEntries` fires. It also forgets log entries it acknowledged, so a committed entry can end up on only one machine. | 5 |
| Disruptive rejoin | A node that was cut off comes back with a high term and deposes a healthy leader, then can't win itself (`TestDisconnectedFollowerCatchesUp`). **Pre-Vote** (Raft thesis §9.6) fixes it: a node first asks "would you vote for me?" without bumping its term. | later (etcd and many others ship it) |
| Leader never notices it's cut off | A partitioned leader keeps taking requests that will only time out. **Check quorum**: a leader that hasn't heard from a majority for an election timeout steps down. | with fast reads (5) |
| No leader hints | A client that asks a follower just gets 503. `leaderID` is already tracked; nobody hands it out yet. | 4 |
| Timeouts are ambiguous | A timed-out write may still commit, so a blind retry could apply it twice | 5 (request IDs) |
| Slow walk-back | Every new leader guesses that followers are up to date, then steps back one entry per round trip | an optimization, when it matters |
| Fixed membership | Can't add or remove nodes | later |

## What stage 4 changes

| Today | Stage 4 |
|-------|---------|
| The caller must find the leader | A client library tries nodes and caches the leader |
| A follower answers 503 | ...with a hint: who it thinks the leader is (`leaderID`) |
| `ErrNotLeader` / `ErrLeaderChanged` end the request | The client retries them on its own, since both mean "did not happen" |
| Test helpers poll `/status` for the leader | Tests use the client, and kill the leader mid-workload |

## Check your understanding

1. Why must the election timeout be much longer than the heartbeat interval? What would happen
   with a 40 ms timeout and 50 ms heartbeats?
2. The leader of a 3-node cluster dies, and the other two time out at exactly the same instant.
   Walk through what happens, and how it eventually resolves.
3. What does a term give you that wall-clock time wouldn't?
4. A follower gets a RequestVote with a newer term from a candidate whose log is stale. What
   does it change, what doesn't it change, and why doesn't it reset its timer?
5. Candidate A's log ends at (index 9, term 2). Candidate B's ends at (index 6, term 3). Who
   is more up-to-date, and why is that the right answer?
6. Explain why two leaders can never exist in the same term. Which piece of state does this
   depend on being saved to disk?
7. A leader is cut off and a client sends it a PUT. What does the leader do with it? What does
   the client eventually see, and when?
8. Why does a new leader append a no-op? Describe what would go wrong without it.
9. Without persistence, describe a crash and restart that produces two leaders in one term.
10. A cut-off leader still thinks it's the leader. Can it give a client a stale read in this
    system? Why not?
