package raft

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// testCluster wires up n Raft servers over one Network and records, per
// server, every ApplyMsg it actually delivers. It is intentionally not
// exported -- it exists only to give the tests in this package a
// realistic, reusable way to drive a cluster, in the same spirit as the
// cluster-config helpers used by MIT 6.824/6.5840's Raft lab, but
// written from scratch for this project.
type testCluster struct {
	t   *testing.T
	n   int
	net *Network

	persisters []*Persister
	applyChs   []chan ApplyMsg

	mu      sync.Mutex
	rafts   []*Raft
	applied []map[int]LogEntry // per-server: index -> entry it applied
}

func newTestCluster(t *testing.T, n int) *testCluster {
	c := &testCluster{
		t:          t,
		n:          n,
		net:        NewNetwork(),
		persisters: make([]*Persister, n),
		applyChs:   make([]chan ApplyMsg, n),
		rafts:      make([]*Raft, n),
		applied:    make([]map[int]LogEntry, n),
	}

	peers := make([]int, n)
	for i := range peers {
		peers[i] = i
	}

	for i := 0; i < n; i++ {
		c.persisters[i] = MakePersister()
		c.applyChs[i] = make(chan ApplyMsg, 1000)
		c.applied[i] = make(map[int]LogEntry)
		c.rafts[i] = Make(i, peers, c.net, c.persisters[i], c.applyChs[i])
		go c.drain(i)
	}
	return c
}

// drain continuously consumes server i's applyCh for the lifetime of the
// test, recording what was applied and failing the test immediately if
// it ever sees two different commands applied at the same index (the
// one safety property that would be catastrophic to miss).
func (c *testCluster) drain(i int) {
	for msg := range c.applyChs[i] {
		if !msg.CommandValid {
			continue
		}
		c.mu.Lock()
		if prev, ok := c.applied[i][msg.CommandIndex]; ok {
			if prev.Command != msg.Command || prev.Term != msg.CommandTerm {
				c.t.Errorf("server %d: index %d applied twice with different values: first {term=%d cmd=%v}, then {term=%d cmd=%v}",
					i, msg.CommandIndex, prev.Term, prev.Command, msg.CommandTerm, msg.Command)
			}
		}
		c.applied[i][msg.CommandIndex] = LogEntry{Index: msg.CommandIndex, Term: msg.CommandTerm, Command: msg.Command}
		c.mu.Unlock()
	}
}

func (c *testCluster) shutdown() {
	for _, rf := range c.rafts {
		rf.Kill()
	}
}

func (c *testCluster) disconnect(i int)          { c.net.Disconnect(i) }
func (c *testCluster) connect(i int)             { c.net.Connect(i) }
func (c *testCluster) partition(groups ...[]int) { c.net.SetPartition(groups...) }
func (c *testCluster) heal()                     { c.net.Heal() }

// crash kills server i's Raft instance (detaching it from the network)
// without discarding its Persister, so restart can bring it back with
// exactly the state it last persisted.
func (c *testCluster) crash(i int) {
	c.mu.Lock()
	rf := c.rafts[i]
	c.mu.Unlock()
	rf.Kill()
}

// restart replaces server i with a brand new *Raft sharing the same
// persister (and the same applyCh/drain goroutine), simulating a
// process restart that recovers persisted state from disk.
func (c *testCluster) restart(i int) {
	peers := make([]int, c.n)
	for j := range peers {
		peers[j] = j
	}
	c.mu.Lock()
	c.rafts[i] = Make(i, peers, c.net, c.persisters[i], c.applyChs[i])
	c.mu.Unlock()
}

func (c *testCluster) raft(i int) *Raft {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rafts[i]
}

// checkOneLeader polls the cluster until exactly one live server
// believes it is leader at the highest term anyone is reporting, then
// returns its id. It fails the test outright if it ever observes two
// servers claiming leadership in the very same term, which would be a
// genuine safety violation rather than an expected transient state.
//
// checkOneLeader is commonly called right after a disruptive action
// (crash, disconnect, partition). A leader that just got cut off from
// the rest of the cluster has no way to know that yet, so it keeps
// reporting itself as leader -- at its old term -- indefinitely (it
// never hears anything that would tell it otherwise). That makes it
// look perfectly "stable" even though it is stale. The only reliable
// way to avoid mistaking it for the answer is to give the reachable
// majority enough time to actually finish a fresh election first:
// electionSettle below is sized to comfortably cover a couple of
// election-timeout rounds (accounting for a split vote needing a
// retry). After that, the leader at the *highest* term is trusted,
// debounced across two consecutive polls as a cheap extra safety net.
func (c *testCluster) checkOneLeader() int {
	const electionSettle = 2 * (minElectionTimeout + electionTimeoutFuzz)
	time.Sleep(electionSettle)

	lastTerm, lastID, stable := -1, -1, 0
	for iters := 0; iters < 40; iters++ {
		time.Sleep(150 * time.Millisecond)

		leadersByTerm := map[int][]int{}
		for i := 0; i < c.n; i++ {
			rf := c.raft(i)
			if rf == nil || rf.killed() {
				continue
			}
			term, isLeader := rf.GetState()
			if isLeader {
				leadersByTerm[term] = append(leadersByTerm[term], i)
			}
		}

		best := -1
		for term, ids := range leadersByTerm {
			if len(ids) > 1 {
				c.t.Fatalf("term %d has %d leaders (%v): split brain", term, len(ids), ids)
			}
			if term > best {
				best = term
			}
		}

		if best == -1 {
			lastTerm, lastID, stable = -1, -1, 0
			continue
		}
		id := leadersByTerm[best][0]
		if best == lastTerm && id == lastID {
			stable++
		} else {
			lastTerm, lastID, stable = best, id, 1
		}
		if stable >= 2 {
			return id
		}
	}
	c.t.Fatalf("no stable leader elected within timeout")
	return -1
}

// checkNoLeader asserts that no live server currently believes it is
// leader. Used to confirm a minority partition makes no progress.
func (c *testCluster) checkNoLeader() {
	for i := 0; i < c.n; i++ {
		rf := c.raft(i)
		if rf == nil || rf.killed() {
			continue
		}
		if _, isLeader := rf.GetState(); isLeader {
			c.t.Fatalf("server %d claims leadership but no quorum should be reachable", i)
		}
	}
}

// submitAndWait submits cmd to the given leader and waits (polling) for
// it to be applied on at least n/2+1 servers, returning the index it
// committed at. It fails the test if that doesn't happen within budget.
func (c *testCluster) submitAndWait(leader int, cmd interface{}, budget time.Duration) int {
	rf := c.raft(leader)
	idx, _, isLeader := rf.Submit(cmd)
	if !isLeader {
		c.t.Fatalf("server %d is not leader, cannot submit %v", leader, cmd)
	}

	deadline := time.Now().Add(budget)
	for time.Now().Before(deadline) {
		if c.countApplied(idx, cmd) >= c.n/2+1 {
			return idx
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("command %v (index %d) not applied on a majority within %v", cmd, idx, budget)
	return idx
}

func (c *testCluster) countApplied(index int, cmd interface{}) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	for i := 0; i < c.n; i++ {
		if e, ok := c.applied[i][index]; ok && e.Command == cmd {
			count++
		}
	}
	return count
}

func (c *testCluster) isApplied(server, index int, cmd interface{}) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.applied[server][index]
	return ok && e.Command == cmd
}

// waitUntil polls cond (at a short interval) until it returns true or
// budget elapses, failing the test with msg on timeout.
func (c *testCluster) waitUntil(budget time.Duration, cond func() bool, msgFmt string, args ...interface{}) {
	deadline := time.Now().Add(budget)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf(fmt.Sprintf(msgFmt, args...))
}
