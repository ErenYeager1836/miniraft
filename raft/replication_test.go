package raft

import (
	"testing"
	"time"
)

// TestLogReplicationBasic checks the ordinary, no-failures path: a
// leader's submitted commands are applied, in order, on every server in
// the cluster.
func TestLogReplicationBasic(t *testing.T) {
	c := newTestCluster(t, 3)
	defer c.shutdown()

	leader := c.checkOneLeader()

	cmds := []interface{}{"SET a=1", "SET b=2", "SET c=3"}
	var indices []int
	for _, cmd := range cmds {
		indices = append(indices, c.submitAndWait(leader, cmd, 2*time.Second))
	}

	// All three entries must eventually be applied, in order, on every
	// server -- not just a majority.
	for i := 0; i < 3; i++ {
		c.waitUntil(2*time.Second, func() bool {
			for j, idx := range indices {
				if !c.isApplied(i, idx, cmds[j]) {
					return false
				}
			}
			return true
		}, "server %d never applied all 3 commands", i)
	}

	if indices[0] >= indices[1] || indices[1] >= indices[2] {
		t.Fatalf("expected strictly increasing commit indices, got %v", indices)
	}
}

// TestNoCommitWithoutMajority verifies the core safety property behind
// Raft's commit rule: a leader that cannot reach a majority must not
// apply (anywhere) an entry it has only appended to its own log. This
// is what makes it safe for a client to treat "applied on a majority"
// as durable.
func TestNoCommitWithoutMajority(t *testing.T) {
	c := newTestCluster(t, 3)
	defer c.shutdown()

	leader := c.checkOneLeader()
	var others []int
	for i := 0; i < 3; i++ {
		if i != leader {
			others = append(others, i)
		}
	}
	// Isolate *everyone* except the leader: now no server, including
	// the leader, can reach a majority (2 of 3).
	c.disconnect(others[0])
	c.disconnect(others[1])

	rf := c.raft(leader)
	idx, _, isLeader := rf.Submit("isolated-write")
	if !isLeader {
		t.Fatalf("expected server %d to still consider itself leader right after disconnecting its followers", leader)
	}

	time.Sleep(500 * time.Millisecond)
	if n := c.countApplied(idx, "isolated-write"); n != 0 {
		t.Fatalf("entry was applied on %d servers without ever reaching a majority -- safety violation", n)
	}

	// The cluster must still recover: reconnect and confirm a *new*
	// write succeeds. (The uncommitted write above is allowed to be
	// lost -- it never reached a majority, so Raft makes no durability
	// promise about it; that's expected, not a bug.)
	c.connect(others[0])
	c.connect(others[1])
	newLeader := c.checkOneLeader()
	c.submitAndWait(newLeader, "after-reconnect-write", 4*time.Second)
}

// TestReplicationWithDisconnectedMinority checks that a leader can
// still make progress -- and commit new entries -- as long as it can
// reach a majority, even while a minority of followers is completely
// unreachable. It also checks that the disconnected minority catches up
// once reconnected.
func TestReplicationWithDisconnectedMinority(t *testing.T) {
	c := newTestCluster(t, 5)
	defer c.shutdown()

	leader := c.checkOneLeader()
	var followers []int
	for i := 0; i < 5; i++ {
		if i != leader {
			followers = append(followers, i)
		}
	}
	minority := followers[:2] // 2 of 5: still leaves leader+2 = majority
	for _, id := range minority {
		c.disconnect(id)
	}

	idx := c.submitAndWait(leader, "majority-write", 3*time.Second)

	// The disconnected minority must not have this entry yet.
	for _, id := range minority {
		if c.isApplied(id, idx, "majority-write") {
			t.Fatalf("disconnected server %d applied an entry it could not have received", id)
		}
	}

	// Reconnect; the minority must catch up (log repair via
	// AppendEntries) even if reconnecting triggers a brief re-election
	// (an isolated server's election timer keeps firing while cut off,
	// so it can rejoin with an inflated term -- see README "Known
	// Limitations: no Pre-Vote").
	for _, id := range minority {
		c.connect(id)
	}
	for _, id := range minority {
		c.waitUntil(4*time.Second, func() bool {
			return c.isApplied(id, idx, "majority-write")
		}, "server %d never caught up after reconnecting", id)
	}
}
