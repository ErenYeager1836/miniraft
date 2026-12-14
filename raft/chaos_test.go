package raft

import (
	"math/rand"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"
)

// TestChaos runs a 5-node cluster through a random schedule of crashes,
// restarts, partitions, packet loss and client submits, then checks
// Raft's safety properties (§5.2, §5.3, §5.4 of the paper):
//
//   - Election safety: at most one leader per term, sampled throughout.
//   - Log matching: if two logs hold an entry with the same index and
//     term, the logs are identical up to that index.
//   - State machine safety: no two servers apply different commands at
//     the same index.
//   - Leader completeness: every applied entry is in the final leader's
//     log at the same index and term.
//
// It also checks liveness at the end: once the faults stop, the cluster
// elects a leader and commits a new command on every server.
//
// The schedule comes from a seed that is printed on every run. To replay
// a failure, set MINIRAFT_CHAOS_SEED to that value. MINIRAFT_CHAOS_DURATION
// (a Go duration, default 8s) sets how long faults are injected.
func TestChaos(t *testing.T) {
	seed := time.Now().UnixNano()
	if s := os.Getenv("MINIRAFT_CHAOS_SEED"); s != "" {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			t.Fatalf("bad MINIRAFT_CHAOS_SEED %q: %v", s, err)
		}
		seed = v
	}
	duration := 8 * time.Second
	if s := os.Getenv("MINIRAFT_CHAOS_DURATION"); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil {
			t.Fatalf("bad MINIRAFT_CHAOS_DURATION %q: %v", s, err)
		}
		duration = d
	}
	t.Logf("chaos seed %d (replay with MINIRAFT_CHAOS_SEED=%d), duration %v", seed, seed, duration)
	rng := rand.New(rand.NewSource(seed))

	const n = 5
	c := newTestCluster(t, n)
	defer c.shutdown()
	c.net.SetDelay(1*time.Millisecond, 20*time.Millisecond)
	c.net.SetDropRate(0.1)

	// Election safety monitor.
	stopMonitor := make(chan struct{})
	var monitorWG sync.WaitGroup
	monitorWG.Add(1)
	go func() {
		defer monitorWG.Done()
		leaderOf := map[int]int{}
		for {
			select {
			case <-stopMonitor:
				return
			case <-time.After(5 * time.Millisecond):
			}
			for i := 0; i < n; i++ {
				rf := c.raft(i)
				if rf.killed() {
					continue
				}
				term, isLeader := rf.GetState()
				if !isLeader {
					continue
				}
				if prev, ok := leaderOf[term]; ok && prev != i {
					t.Errorf("election safety: servers %d and %d were both leader in term %d", prev, i, term)
				}
				leaderOf[term] = i
			}
		}
	}()

	crashed := map[int]bool{}
	nextCmd := 1
	deadline := time.Now().Add(duration)
	for time.Now().Before(deadline) {
		switch r := rng.Intn(100); {
		case r < 15 && len(crashed) < 2:
			i := rng.Intn(n)
			if !crashed[i] {
				c.crash(i)
				crashed[i] = true
			}
		case r < 30 && len(crashed) > 0:
			for i := range crashed {
				c.restart(i)
				delete(crashed, i)
				break
			}
		case r < 40:
			perm := rng.Perm(n)
			cut := 1 + rng.Intn(n-1)
			c.partition(perm[:cut], perm[cut:])
		case r < 55:
			c.heal()
		default:
			for k := 0; k < 1+rng.Intn(5); k++ {
				for i := 0; i < n; i++ {
					if crashed[i] {
						continue
					}
					if _, _, ok := c.raft(i).Submit(nextCmd); ok {
						nextCmd++
						break
					}
				}
			}
		}
		time.Sleep(time.Duration(50+rng.Intn(250)) * time.Millisecond)
	}

	// Stop the faults and check the cluster recovers.
	c.net.SetDropRate(0)
	c.heal()
	for i := range crashed {
		c.restart(i)
	}
	leader := c.checkOneLeader()
	final := nextCmd
	idx := c.submitAndWait(leader, final, 10*time.Second)
	c.waitUntil(10*time.Second, func() bool { return c.countApplied(idx, final) == n },
		"final command %d (index %d) not applied on all %d servers", final, idx, n)

	close(stopMonitor)
	monitorWG.Wait()

	// State machine safety across servers.
	c.mu.Lock()
	byIndex := map[int]LogEntry{}
	for i := 0; i < n; i++ {
		for index, e := range c.applied[i] {
			if prev, ok := byIndex[index]; ok && (prev.Command != e.Command || prev.Term != e.Term) {
				t.Errorf("state machine safety: index %d applied as {term %d, %v} on one server and {term %d, %v} on server %d",
					index, prev.Term, prev.Command, e.Term, e.Command, i)
			}
			byIndex[index] = e
		}
	}
	c.mu.Unlock()

	// Log matching and leader completeness.
	logs := make([][]LogEntry, n)
	for i := 0; i < n; i++ {
		rf := c.raft(i)
		rf.mu.Lock()
		logs[i] = append([]LogEntry(nil), rf.log...)
		rf.mu.Unlock()
	}
	for a := 0; a < n; a++ {
		for b := a + 1; b < n; b++ {
			checkLogMatching(t, a, b, logs[a], logs[b])
		}
	}
	for index, e := range byIndex {
		l := logs[leader]
		if index >= len(l) || l[index].Term != e.Term || l[index].Command != e.Command {
			t.Errorf("leader completeness: applied entry {index %d, term %d, %v} is missing from leader %d's log", index, e.Term, e.Command, leader)
		}
	}
	t.Logf("submitted %d commands, %d indexes applied, final log length %d", nextCmd, len(byIndex), len(logs[leader])-1)
}

func checkLogMatching(t *testing.T, a, b int, la, lb []LogEntry) {
	t.Helper()
	limit := len(la)
	if len(lb) < limit {
		limit = len(lb)
	}
	// Find the highest index where both logs have the same term; the
	// property says everything up to there must be identical.
	top := -1
	for i := limit - 1; i >= 0; i-- {
		if la[i].Term == lb[i].Term {
			top = i
			break
		}
	}
	for i := 0; i <= top; i++ {
		if la[i].Term != lb[i].Term || la[i].Command != lb[i].Command {
			t.Errorf("log matching: servers %d and %d agree at index %d (term %d) but differ at index %d: {term %d, %v} vs {term %d, %v}",
				a, b, top, la[top].Term, i, la[i].Term, la[i].Command, lb[i].Term, lb[i].Command)
			return
		}
	}
}
