package raft

import (
	"testing"
	"time"
)

// TestNetworkPartitionSplitBrain is the headline safety test: it splits
// a 5-node cluster so the old leader ends up alone with just one other
// server (a minority), forces the majority side to elect a new leader
// and commit a write without the old leader, then heals the partition
// and checks that:
//
//  1. the old leader's write (made while partitioned, never acknowledged
//     by a majority) is never applied anywhere, on either side of the
//     partition, before OR after healing;
//  2. the majority side's write is applied on every server in the
//     majority while still partitioned;
//  3. after healing, the whole cluster converges on a single leader and
//     every live server ends up with the committed write applied;
//  4. at no point do two servers report being leader in the same term
//     (checked by checkOneLeader on every call).
func TestNetworkPartitionSplitBrain(t *testing.T) {
	c := newTestCluster(t, 5)
	defer c.shutdown()

	leader := c.checkOneLeader()

	var rest []int
	for i := 0; i < 5; i++ {
		if i != leader {
			rest = append(rest, i)
		}
	}
	minorityPeer := rest[0]
	majority := rest[1:] // the other 3 servers

	// {leader, minorityPeer} (2 servers: a minority of 5) vs majority
	// (the other 3: a majority of 5).
	c.partition([]int{leader, minorityPeer}, majority)

	rf := c.raft(leader)
	minorityIdx, _, isLeader := rf.Submit("minority-write")
	if !isLeader {
		t.Fatalf("partitioned-away leader should still believe itself leader until it hears otherwise")
	}

	newLeader := c.checkOneLeader()
	if newLeader == leader || newLeader == minorityPeer {
		t.Fatalf("new leader %d must come from the majority partition %v, not the isolated minority", newLeader, majority)
	}
	majorityIdx := c.submitAndWait(newLeader, "majority-write", 3*time.Second)

	time.Sleep(300 * time.Millisecond)
	if n := c.countApplied(minorityIdx, "minority-write"); n != 0 {
		t.Fatalf("minority-side write was applied on %d servers despite never reaching a majority -- safety violation", n)
	}
	for _, id := range majority {
		if !c.isApplied(id, majorityIdx, "majority-write") {
			t.Fatalf("majority server %d should have the committed majority-write applied", id)
		}
	}
	for _, id := range []int{leader, minorityPeer} {
		if c.isApplied(id, majorityIdx, "majority-write") {
			t.Fatalf("partitioned-away server %d should not see the majority-side write while still partitioned", id)
		}
	}

	// Heal. The cluster must converge: one leader, and the committed
	// write present everywhere live.
	c.heal()
	c.checkOneLeader()

	for i := 0; i < 5; i++ {
		id := i
		c.waitUntil(5*time.Second, func() bool {
			return c.isApplied(id, majorityIdx, "majority-write")
		}, "server %d never converged on the committed majority-write after the partition healed", id)
	}

	// The never-committed minority-write must stay gone for good -- it
	// must not resurface once the old leader's log gets reconciled
	// (truncated to match the new leader's) after healing.
	time.Sleep(300 * time.Millisecond)
	if n := c.countApplied(minorityIdx, "minority-write"); n != 0 {
		t.Fatalf("uncommitted minority-write resurfaced after healing (applied on %d servers) -- safety violation", n)
	}
}

// TestPartitionedLeaderCannotCommitAlone is a smaller, more direct
// variant: a leader completely alone (every other server unreachable)
// must never be able to apply anything, no matter how long it waits.
func TestPartitionedLeaderCannotCommitAlone(t *testing.T) {
	c := newTestCluster(t, 3)
	defer c.shutdown()

	leader := c.checkOneLeader()
	var others []int
	for i := 0; i < 3; i++ {
		if i != leader {
			others = append(others, i)
		}
	}
	c.partition([]int{leader}, others)

	rf := c.raft(leader)
	idx, _, isLeader := rf.Submit("lone-write")
	if !isLeader {
		t.Fatalf("expected %d to still believe itself leader immediately after partitioning", leader)
	}

	time.Sleep(600 * time.Millisecond)
	if n := c.countApplied(idx, "lone-write"); n != 0 {
		t.Fatalf("a leader with zero reachable followers applied an entry (on %d servers) -- safety violation", n)
	}

	c.heal()
	newLeader := c.checkOneLeader()
	c.submitAndWait(newLeader, "post-heal-write", 4*time.Second)
}
