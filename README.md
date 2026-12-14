# miniraft

[![CI](https://github.com/ErenYeager1836/miniraft/actions/workflows/ci.yml/badge.svg)](https://github.com/ErenYeager1836/miniraft/actions/workflows/ci.yml)

A from-scratch Go implementation of the core [Raft consensus algorithm](https://raft.github.io/raft.pdf)
("In Search of an Understandable Consensus Algorithm", Ongaro & Ousterhout),
built as a portfolio project: leader election, log replication, and the
safety rules that make both of those not lose or corrupt data under
crashes and network partitions.

This README is deliberately explicit about what is and is not
implemented. A Raft implementation nobody can verify, or one that
quietly glosses over missing pieces, isn't worth much — see
[Testing](#testing) and [Non-Goals](#non-goals) below.

## What's implemented

Everything in the original paper's Figure 2, plus the persistence and
safety rules that make it hold together:

- **Leader election** (§5.2): randomized election timeouts, the
  RequestVote RPC, term-based leader legitimacy, and the §5.4.1
  **election restriction** (a candidate only gets a vote if its log is
  at least as up to date as the voter's — this is what prevents a
  server missing committed entries from ever becoming leader).
- **Log replication** (§5.3): the AppendEntries RPC (doubling as the
  heartbeat when empty), consistency-check-driven truncation of
  conflicting follower suffixes, and a fast log-backtracking extension
  (`ConflictTerm`/`ConflictIndex` in `AppendEntriesReply`) so a leader
  can recover a far-behind follower in one round trip instead of one
  entry at a time. Each follower has its own replicator goroutine, which
  sends as soon as a command is submitted or the commit index moves
  (not only on the heartbeat tick).
- **Commit rule** (§5.3/§5.4.2): an entry is committed once stored on a
  majority *and* it was created in the leader's current term — entries
  from earlier terms are never committed by counting replicas directly
  (the Figure 8 scenario the paper calls out), only as a side effect of
  a later current-term entry committing.
- **Persistent state** (Figure 2): `currentTerm`, `votedFor`, and the
  full `log` are saved (via a `Persister`) on every mutation, before
  that mutation is allowed to affect any RPC reply. Tests simulate a
  process restart by constructing a fresh `Raft` over the same
  `Persister` and checking the recovered state matches exactly.
- **A simulated, unreliable network** (`Network` in `raft/network.go`):
  an in-process transport with configurable delay, random packet loss,
  per-node disconnect, and arbitrary partitioning into groups — so tests
  can exercise real distributed-systems failure modes without opening a
  single socket. (This general shape — a fake RPC layer purpose-built
  for testing Raft in one process — is the same one used by teaching
  infrastructure like MIT 6.824/6.5840's "labrpc"; this is an
  independent implementation written for this project, not a copy of
  that code.)

## Non-Goals (deliberately not implemented)

Scoped out to keep what *is* here correct and well-tested, rather than
spreading effort thin:

- **Log compaction / snapshotting** (§7). The log grows unboundedly;
  there is no `InstallSnapshot` RPC, no `SaveStateAndSnapshot`, no way
  to discard old entries. Fine for a teaching/portfolio implementation
  and for the test suite's timescales; a real deployment would need
  this.
- **Cluster membership changes** (§6). The set of servers is fixed at
  cluster creation (`Make` takes a static peer list); there is no
  joint-consensus or single-server-change protocol for adding/removing
  nodes live.
- **Client-facing linearizable read/write API, request deduplication,
  or a state machine/service layer** (§8). This package implements the
  consensus module only — `Submit`/`ApplyMsg` is the same boundary the
  paper describes between Raft and the service above it. Wiring up a
  replicated KV store or similar on top is a natural next step, but
  isn't included here.
- **Pre-Vote.** This is *base* Raft as specified in the paper, which
  does not include the Pre-Vote extension described in later work
  (e.g. Ongaro's dissertation, the Raft "four modifications" note). One
  consequence: a server that's been partitioned away keeps incrementing
  its term every election timeout while isolated, and can briefly
  disrupt the real leader with a high-term RequestVote once it
  reconnects — even though its stale log means it can never actually
  *win* that election. Safety is preserved (see
  `TestNetworkPartitionSplitBrain`, `TestReplicationWithDisconnectedMinority`),
  but a brief re-election can happen on reconnect. This is expected,
  textbook basic-Raft behavior, not a bug.

## Design

### State machine

Every server is in exactly one of three roles (Figure 4 of the paper):

```
                     times out,
                   starts election
      ┌────────────────────────────────┐
      │                                │
      ▼                                │
 ┌─────────┐   wins majority    ┌───────────┐
 │Follower │ ─────────────────► │ Candidate │
 └─────────┘                    └───────────┘
      ▲                                │  │
      │  discovers current leader      │  │ times out,
      │  or higher term                │  │ new election
      │                                │  ▼
      │                           ┌─────────┐
      └────── discovers higher ───│ Leader  │
              term (via RPC reply)└─────────┘
```

### RPC flow

```
 Client                 Leader                 Follower(s)
   │                      │                        │
   │── Submit(cmd) ──────►│                        │
   │                      │ 1. append to local log │
   │                      │ 2. persist             │
   │                      │                        │
   │                      │── AppendEntries ──────►│ 3. consistency check
   │                      │   (PrevLogIndex/Term,   │    (PrevLogIndex/Term
   │                      │    Entries, LeaderCommit)│    must match)
   │                      │                        │ 4. append + persist
   │                      │◄────── reply ──────────│ 5. reply Success
   │                      │  (Success, or           │
   │                      │   ConflictTerm/Index)   │
   │                      │                        │
   │                      │ 6. majority replicated →│
   │                      │    advance commitIndex  │
   │                      │ 7. apply to state machine (ApplyMsg on applyCh)
   │                      │    (followers apply once LeaderCommit says so)
```

A `Submit` call returns as soon as the entry is appended locally — it
does **not** block for commitment. The caller must watch `applyCh` for
an `ApplyMsg` with a matching `CommandIndex` to know the entry actually
committed (and even then, only in the term it expects — see
`CommandTerm`). This mirrors the paper precisely: Raft makes no promise
about *when* an entry commits, only that once it's reported committed,
it's durable and won't be overwritten.

### Package layout

| File | Contents |
|---|---|
| `raft/types.go` | `Role`, `LogEntry`, `ApplyMsg`, and the four RPC arg/reply structs |
| `raft/persister.go` | `Persister`: stand-in for durable on-disk storage |
| `raft/network.go` | `Network`: simulated unreliable in-process transport |
| `raft/raft.go` | The `Raft` state machine: election, replication, persistence, commit/apply |
| `raft/*_test.go` | The test suite (see below) |

## Testing

```bash
go test ./...                          # functional
go test ./... -race                    # with the race detector (matters a lot here)
go test ./... -race -count=20 -run Test...  # flakiness check on a specific test
go test ./raft -run TestChaos -race -count=10   # more random fault schedules
go test ./raft -run XXX -bench CommitLatency     # Submit-to-apply latency
```

`BenchmarkCommitLatency` (3 nodes, 1-10ms simulated link delay) went from
75ms per command, when entries were only sent on the 75ms heartbeat, to
17ms with per-peer replicators.

The suite (`raft/*_test.go`) covers, specifically:

- **`TestInitialElection`** — a healthy cluster elects exactly one leader.
- **`TestReElectionAfterLeaderCrash`** — killing the leader triggers a
  new election at a strictly higher term.
- **`TestLogReplicationBasic`** — submitted commands are applied, in
  order, on every server.
- **`TestNoCommitWithoutMajority`** / **`TestPartitionedLeaderCannotCommitAlone`** —
  a leader that cannot reach a majority must never apply an entry
  anywhere, no matter how long it waits.
- **`TestReplicationWithDisconnectedMinority`** — a leader keeps
  committing as long as it can still reach a majority, and a
  disconnected minority catches up once reconnected.
- **`TestRejectStaleLeaderRPC`** / **`TestStaleLeaderStepsDownAfterPartitionHeals`** —
  RPCs carrying an old term are rejected (with the receiver's current
  term, so the sender steps down), both as a direct RPC-handler unit
  test and end-to-end across a partition-and-heal.
- **`TestPersistenceAcrossRestart`** / **`TestPersistenceSurvivesLeaderCrash`** —
  `currentTerm`/`votedFor`/`log` survive a simulated crash+restart
  exactly, and the restarted server rejoins and keeps working.
- **`TestFollowerCommitIgnoresUnverifiedSuffix`** — Figure 2's last
  receiver rule: a follower commits only up to the last entry the
  leader's RPC actually verified, never a stale entry past it. (This
  caught a real bug; see `DESIGN.md`.)
- **`TestChaos`** — 5 nodes under a seeded random schedule of crashes,
  restarts, partitions, 10% packet loss and client submits, then checks
  election safety (sampled throughout), log matching, state machine
  safety, leader completeness, and that the cluster recovers and
  commits once faults stop. The seed is printed on every run; replay a
  failure with `MINIRAFT_CHAOS_SEED=<seed>`, and lengthen the run with
  `MINIRAFT_CHAOS_DURATION=60s`.
- **`TestNetworkPartitionSplitBrain`** — the headline safety test: a
  5-node cluster is split so the old leader ends up in a minority
  partition; the majority independently elects a new leader and
  commits; the minority's uncommitted write never surfaces anywhere, on
  either side of the partition, before or after healing; and the whole
  cluster converges on one leader with no two servers ever reporting
  leadership in the same term.

Apart from two RPC-handler unit tests, tests communicate only through
the real `Network`/RPC path, and a background
"drain" goroutine per server checks, for the lifetime of every test,
that no server ever applies two different commands at the same log
index — the one property whose violation would mean actual data
corruption, not just a failed assertion.

This was run repeatedly during development (`-race -count=10` to
`-count=20` on the election/replication/partition tests) specifically
because a flaky Raft test usually means a real correctness bug, not
test noise — not something to paper over with a longer sleep.

## Running the demo

```bash
go run ./cmd/demo
```

Boots a 3-node cluster in one process, waits for a leader, submits a
few commands, prints each node's view of its applied state, then kills
the leader and shows automatic failover.

## License

MIT — see [LICENSE](LICENSE).
