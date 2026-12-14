package raft

import (
	"testing"
	"time"
)

// BenchmarkCommitLatency measures how long one command takes from Submit
// on the leader until the leader applies it, in a healthy 3-node cluster
// with no network delay. Commands are submitted one at a time, so this is
// latency, not throughput.
func BenchmarkCommitLatency(b *testing.B) {
	c := newTestCluster(b, 3)
	defer c.shutdown()
	leader := waitForLeader(b, c)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cmd := i + 1
		idx, _, ok := c.raft(leader).Submit(cmd)
		if !ok {
			b.Fatalf("server %d lost leadership during the benchmark", leader)
		}
		for !c.isApplied(leader, idx, cmd) {
			time.Sleep(100 * time.Microsecond)
		}
	}
}

// waitForLeader is a lighter version of checkOneLeader for benchmarks,
// which run in a healthy cluster where a single poll is enough.
func waitForLeader(tb testing.TB, c *testCluster) int {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for i := 0; i < c.n; i++ {
			if _, isLeader := c.raft(i).GetState(); isLeader {
				return i
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	tb.Fatalf("no leader elected within 5s")
	return -1
}
