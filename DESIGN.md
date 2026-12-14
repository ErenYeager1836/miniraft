# miniraft: design notes

This doc explains the reasoning behind the choices in `raft/*.go`.
`README.md` covers what is implemented, what is not, and which paper
sections map to which code.

## Problem statement

The goal is a correct, from-scratch implementation of core Raft (leader
election, log replication, persistence: Figure 2 of the Raft paper) in
Go, verified the way distributed-systems code has to be verified: not by
reading the paper and writing code that looks right, but by running it
under `-race` against a simulated network that drops, delays,
disconnects and partitions nodes, and checking the safety properties
whose violation would mean real data corruption.

## Key design decisions and alternatives considered

### A simulated in-process network, not real sockets

`raft/network.go`'s `Network` type delivers RPCs as direct Go function
calls between in-process `*Raft` instances, with configurable delay
(`SetDelay`), random packet loss (`SetDropRate`), per-node disconnects
(`Disconnect`/`Connect`), and partitioning (`SetPartition`/`Heal`) layered
on top. The alternative — real TCP/gRPC between separate processes or
goroutines bound to actual ports — was rejected for the same reason
`labrpc`-style harnesses exist in Raft teaching material (the README
notes this is independently written but the "same general shape" as MIT
6.824/6.5840's labrpc): a real socket layer makes *every* fault-injection
scenario (a partition, a dropped packet, a disconnect mid-RPC) dramatically
harder to construct deterministically and makes tests slow and flaky for
reasons that have nothing to do with Raft's own correctness. `Network.call`
explicitly re-checks reachability *after* the simulated delay
(`n.reachable(from, to)` is checked both before sending and again before
the reply is considered delivered — see the comment in `network.go`)
specifically so a link cut mid-flight loses the reply exactly like a real
network would, which is the detail that makes the simulation worth
trusting rather than just convenient.

### No Pre-Vote extension — base paper Raft only

The README documents this directly as a deliberate scope decision, not an
oversight: `startElection` in `raft/raft.go` increments `currentTerm`
unconditionally on an election timeout, with no "check if I could actually
win before bumping my term" pre-check. The consequence is real and
specifically named: a partitioned-away server keeps incrementing its term
every election timeout while isolated, and can disrupt the real leader
with a single high-term `RequestVote` on reconnect even though its stale
log guarantees it can never win. The alternative (Pre-Vote, from Ongaro's
dissertation and later Raft implementations) would eliminate that
disruption, but was explicitly left out because this project targets the
paper's Figure 2 algorithm, and the test suite (`TestNetworkPartitionSplitBrain`,
`TestReplicationWithDisconnectedMinority`) is built to prove that the
disruption is cosmetic (a brief re-election) rather than a safety
violation — which is the right bar for "is base Raft correctly
implemented," even though it leaves a known, textbook availability wrinkle
in place.

### Condition-variable-driven applier goroutine, not a blocking send under the lock

`applier()` in `raft/raft.go` is a dedicated goroutine that waits on
`rf.applyCond` (a `sync.Cond` over `rf.mu`) and sends completed entries on
`applyCh` *outside* the lock (`rf.mu.Unlock()` before the channel send,
re-locking after). The simpler alternative — deliver `ApplyMsg` directly
from `advanceCommitIndexLocked` or `AppendEntries` while already holding
`rf.mu` — was rejected because it would deadlock the moment the consumer
of `applyCh` is slow or not yet reading: a blocking channel send while
holding the server's only mutex stalls *every* other RPC handler and
background goroutine on that server indefinitely. Decoupling apply
delivery into its own goroutine, signaled by `Broadcast`/`Signal` calls
from the commit-index-advancing paths, means a slow consumer only delays
applying entries to the state machine — it can never block replication,
elections, or persistence.

### Fast log-backtracking (`ConflictTerm`/`ConflictIndex`), not one-entry-at-a-time recovery

The paper's base algorithm allows a leader to recover a far-behind
follower one entry per RPC round trip (decrement `nextIndex` by one on
each failed `AppendEntries` and retry). `AppendEntries`'s reply path in
`raft/raft.go` instead implements the paper's suggested optimization
directly: on a log mismatch, the follower reports the conflicting term and
the first index of that term (`reply.ConflictTerm`, `reply.ConflictIndex`),
and the leader's `replicateToPeer` uses that to jump `nextIndex` back by a
whole term's worth of entries in one round trip rather than one entry at
a time. This was chosen deliberately rather than left as a "future
optimization" because the test suite exercises genuinely far-behind
followers (disconnect-and-reconnect scenarios), where one-at-a-time
recovery would make tests slow without adding any correctness value worth
demonstrating — the interesting correctness property (committed entries
never get lost or overwritten) is identical either way, so there was no
tradeoff in skipping the slower, simpler version.

### One replicator goroutine per peer, kicked on demand

The leader runs one `replicator` goroutine per follower for each term it
leads. A replicator sends one `AppendEntries` at a time, and it wakes
when it is *kicked*: by the heartbeat ticker, by `Submit`, by the commit
index advancing, or by its own rejected RPC (so log backtracking does not
wait for the next tick). Kicks go into a channel with a buffer of one, so
any number of kicks while an RPC is in flight collapse into a single
follow-up RPC that carries everything new.

The first version sent `AppendEntries` only on the 75ms heartbeat tick,
so every command waited up to a full heartbeat before it was even sent,
and followers learned about commits one tick later again.
`BenchmarkCommitLatency` (Submit until the leader applies, 3 nodes,
1-10ms simulated link delay) measured 75ms per command before and 17ms
after. The remaining time is the network round trip, plus waiting for an
in-flight heartbeat when a command arrives mid-RPC; pipelining several
RPCs per peer would remove the second part at the cost of handling
out-of-order replies.

### Generous, test-environment-tuned election timeouts

`minElectionTimeout = 300ms`, `electionTimeoutFuzz = 300ms`, and
`heartbeatInterval = 75ms` in `raft/raft.go` are wider than the paper's
illustrative 150–300ms example. The comment directly above these
constants states why: this implementation is exercised under `go test
-race`, which measurably slows goroutine scheduling, and generous
timeouts are what keeps the test suite from being flaky on a loaded CI
machine while still finishing in a few seconds per test. This is an
explicit acknowledgment that the "right" timeout value depends on the
execution environment, not a fixed constant from the paper — a real
deployment would tune these against actual network RTT and machine load,
not copy these numbers.

## Tradeoffs explicitly accepted

- **No log compaction/snapshotting (§7).** `rf.log` is a single unbounded
  slice; `lastLogIndexLocked`/`lastLogTermLocked` always index into the
  full history since cluster creation. This buys considerable
  implementation simplicity (no `InstallSnapshot` RPC, no separate
  "which index does my snapshot cover" bookkeeping intersecting with the
  conflict-term backtracking logic) at the direct cost that memory and
  persisted-state size grow without bound for the lifetime of the
  cluster.
- **No cluster membership changes (§6).** `Make` takes a static peer list;
  `rf.peers` never changes after construction. This avoids the real
  complexity of joint consensus (overlapping old/new quorums during a
  reconfiguration), at the cost that adding or removing a node requires
  restarting the entire cluster with a new peer list rather than a live
  operation.
- **Consensus-module-only scope — no replicated state machine, no
  client-facing linearizable API, no request deduplication (§8).**
  `Submit`/`ApplyMsg` is exactly the boundary the paper describes between
  Raft and the service above it; there is no KV store or similar built on
  top in this package. This keeps the thing actually being tested (core
  consensus safety) sharply scoped, at the cost that this package alone
  is not a usable replicated service — it needs a service layer wired on
  top of `applyCh` to be one.
- **A `Submit` call returns immediately on local append, not on commit.**
  The caller must watch `applyCh` for a matching `CommandIndex` (and
  `CommandTerm`, since an entry can be overwritten before it commits if
  the submitting leader loses an election) to know an entry actually
  committed. This mirrors the paper precisely but pushes a real
  correctness burden onto any caller: a service built on top must handle
  "I submitted this, but it was never applied because the leader changed"
  as a normal, expected outcome, not an edge case.

## What would change at 10x/100x scale

The single highest-impact change at any real scale is log compaction and
snapshotting (§7), and it isn't close. Right now `rf.log` grows by exactly
one entry per committed command, forever, held fully in memory on every
server and rewritten to the `Persister` in full on every mutation
(`persistLocked` serializes `rf.currentTerm`, `rf.votedFor`, and the
*entire* `rf.log` via `gob` on every single term/vote/log change). At 10x
the command volume, persistence cost alone — re-serializing a 10x-larger
log on every mutation — becomes the dominant cost on the write path, not
network RPCs. At 100x, a server that's been disconnected for any
meaningful time cannot practically catch up: the leader's `replicateToPeer`
only ever sends log suffixes, with no path for "this follower is so far
behind that replaying its missing entries one term-backtrack at a time
costs more than just sending it a snapshot." Adding `InstallSnapshot` (an
RPC to transfer a compacted state-machine snapshot plus the log index/term
it corresponds to, with the log then truncated up to that point) is the
specific paper-sanctioned fix, and it's the correct next step before this
implementation could handle any workload with sustained write volume.

Secondary changes that would matter:

- **Cluster membership changes (§6)** become necessary the moment a
  deployment needs to replace a failed node or scale the cluster size
  without a full restart — joint consensus (overlapping quorums during
  the transition) is the standard mechanism, and it interacts directly
  with the commit rule already implemented in `advanceCommitIndexLocked`,
  so it isn't a drop-in addition.
- **Pipelining and explicit batching.** Each replicator already batches
  whatever accumulated while its previous RPC was in flight, but it never
  has more than one RPC outstanding per peer. At high request rates over
  a real network, pipelining (several in-flight RPCs, with replies
  matched to the `nextIndex` they were sent for) would matter more than
  any batching policy.
- **Pre-Vote** stops being a nice-to-have and starts mattering operationally
  at scale: in a larger or more partition-prone deployment, a server that
  spuriously disrupts the real leader on every reconnect (per the
  Non-Goals section) becomes a more frequent, more visible availability
  blip as node count and partition frequency both grow.

## What I'd do differently now

The whole suite passed while a real safety bug was in the code. A follower
advanced its commit index to `min(leaderCommit, last log index)` instead
of Figure 2's `min(leaderCommit, index of last new entry)`. If a follower
held a stale entry from an older term just past the prefix that the
leader's `AppendEntries` had verified, a heartbeat with a higher
`leaderCommit` would commit that stale entry, and two servers could apply
different commands at the same index.

None of the scenario tests could reach that state on purpose, and the
randomized chaos test did not hit it either in repeated runs. What caught
it was reading the receiver rules in Figure 2 line by line against
`AppendEntries`, and what now pins it is
`TestFollowerCommitIgnoresUnverifiedSuffix`, a unit test that builds the
exact log state and calls the handler directly. The lesson: end-to-end
fault injection is necessary but not sufficient. Each rule in Figure 2
deserves its own small test that constructs the state the rule exists
for, because the dangerous states are often too rare for random
schedules to find.

## Failure modes

- **A server partitioned away for an extended period, then reconnected.**
  Per the Non-Goals section, it has been incrementing `currentTerm` every
  election timeout while isolated and rejoins with a term higher than the
  current leader's. `RequestVote`'s term check causes the real leader to
  step down via `becomeFollowerLocked` the moment this stale-log candidate's
  vote request arrives — triggering an unnecessary re-election even
  though the stale candidate's outdated log (checked via the §5.4.1
  election restriction in `RequestVote`) guarantees it cannot actually win.
  Operationally: a brief write unavailability window on every reconnect of
  a long-partitioned node, worse as cluster size or partition frequency
  increases (this is exactly why Pre-Vote exists in later Raft work).
- **Unbounded log growth with no compaction (§7 not implemented).** In
  production terms: a cluster that runs long enough with no snapshot
  mechanism eventually exhausts memory (the full log lives in RAM on every
  server) and disk (the `Persister`'s backing store, `persistLocked`'s
  `gob`-encoded payload, grows every mutation) — not a performance
  degradation but an eventual hard failure with no built-in mitigation.
- **A disconnected minority partition that still has a stale leader.**
  `TestPartitionedLeaderCannotCommitAlone` proves this can't corrupt data
  (the old leader literally cannot advance `commitIndex` without a
  majority in `advanceCommitIndexLocked`), but in production terms this
  manifests as client-visible unavailability: any client still talking to
  the stale leader gets `Submit` calls that silently never commit (the
  caller must notice the `CommandTerm` mismatch on `applyCh`, or notice
  nothing is ever applied, to know to retry against the new leader) —
  there's no redirect-to-current-leader mechanism in this consensus-module-only
  scope; a service layer built on top would need to supply that.
- **A slow or stuck consumer of `applyCh`.** Because `applier()` sends
  outside the lock specifically to avoid this, a stuck consumer stalls
  only the apply pipeline for that one server (entries queue up as
  committed-but-not-yet-applied, `rf.lastApplied` falls behind
  `rf.commitIndex`) — it does not stall replication, voting, or
  persistence on that server, but a sufficiently long stall means that
  server's state machine view falls further and further behind every
  other server's, which a service layer needs to be able to detect and
  surface (e.g. as degraded read staleness), since the consensus module
  itself has no alarm for this.
