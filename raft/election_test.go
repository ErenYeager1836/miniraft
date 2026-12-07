package raft

import (
	"testing"
	"time"
)

// TestInitialElection checks that a healthy 3-node cluster elects
// exactly one leader, with everyone else a follower, and that the
// leader's term is at least 1 (term 0 is never a valid leader term --
// it's reserved for the pre-election sentinel state).
func TestInitialElection(t *testing.T) {
	c := newTestCluster(t, 3)
	defer c.shutdown()

	leader := c.checkOneLeader()
	term, isLeader := c.raft(leader).GetState()
	if !isLeader || term < 1 {
		t.Fatalf("leader %d has invalid state: term=%d isLeader=%v", leader, term, isLeader)
	}

	followers := 0
	for i := 0; i < 3; i++ {
		if i == leader {
			continue
		}
		if c.raft(i).GetRole() == Follower {
			followers++
		}
	}
	if followers != 2 {
		t.Fatalf("expected 2 followers alongside the leader, observed %d", followers)
	}
}

// TestReElectionAfterLeaderCrash checks that when the current leader
// crashes, the remaining majority elects a new, different leader at a
// strictly higher term, and that the new leader stays stable.
func TestReElectionAfterLeaderCrash(t *testing.T) {
	c := newTestCluster(t, 3)
	defer c.shutdown()

	firstLeader := c.checkOneLeader()
	firstTerm, _ := c.raft(firstLeader).GetState()

	c.crash(firstLeader)

	newLeader := c.checkOneLeader()
	if newLeader == firstLeader {
		t.Fatalf("a crashed leader cannot possibly have been re-elected (bug in test harness or crash semantics)")
	}
	newTerm, _ := c.raft(newLeader).GetState()
	if newTerm <= firstTerm {
		t.Fatalf("expected strictly increasing term after re-election, got %d -> %d", firstTerm, newTerm)
	}

	// The new leadership should be stable, not just a one-off blip.
	time.Sleep(300 * time.Millisecond)
	term2, isLeader := c.raft(newLeader).GetState()
	if !isLeader || term2 != newTerm {
		t.Fatalf("new leader %d did not remain stable leader: term=%d isLeader=%v", newLeader, term2, isLeader)
	}
}

// TestRejectStaleLeaderRPC is a focused, cluster-free unit test of the
// AppendEntries/RequestVote handlers' term checks: an RPC carrying an
// older term than the receiver's currentTerm must be rejected and told
// the receiver's (higher) term, so the sender can step down. This is
// the mechanism §5.1 of the Raft paper relies on to get rid of stale
// leaders and stale candidates.
func TestRejectStaleLeaderRPC(t *testing.T) {
	net := NewNetwork()
	rf := Make(0, []int{0, 1}, net, MakePersister(), make(chan ApplyMsg, 10))
	defer rf.Kill()

	// Force the node to a known higher term by winning a vote at that term.
	var voteReply RequestVoteReply
	rf.RequestVote(&RequestVoteArgs{Term: 5, CandidateID: 1, LastLogIndex: 0, LastLogTerm: 0}, &voteReply)
	if !voteReply.VoteGranted {
		t.Fatalf("expected vote granted to bring node to term 5")
	}
	if term, _ := rf.GetState(); term != 5 {
		t.Fatalf("expected currentTerm=5 after granting vote, got %d", term)
	}

	// A "leader" at an old, stale term tries to send AppendEntries.
	var aeReply AppendEntriesReply
	rf.AppendEntries(&AppendEntriesArgs{Term: 2, LeaderID: 2, PrevLogIndex: 0, PrevLogTerm: 0}, &aeReply)
	if aeReply.Success {
		t.Fatalf("stale leader's AppendEntries must be rejected")
	}
	if aeReply.Term != 5 {
		t.Fatalf("rejection reply must carry the receiver's current term (5), got %d", aeReply.Term)
	}

	// Likewise a stale candidate's RequestVote.
	var voteReply2 RequestVoteReply
	rf.RequestVote(&RequestVoteArgs{Term: 3, CandidateID: 3, LastLogIndex: 0, LastLogTerm: 0}, &voteReply2)
	if voteReply2.VoteGranted {
		t.Fatalf("stale candidate's RequestVote must be rejected")
	}
	if voteReply2.Term != 5 {
		t.Fatalf("rejection reply must carry the receiver's current term (5), got %d", voteReply2.Term)
	}
}

// TestStaleLeaderStepsDownAfterPartitionHeals exercises the same rule
// end-to-end in a running cluster: a leader that gets partitioned away,
// during which the remaining majority elects a new leader at a higher
// term, must step down (and stop acting as leader) once the partition
// heals and it hears from the new leader.
func TestStaleLeaderStepsDownAfterPartitionHeals(t *testing.T) {
	c := newTestCluster(t, 3)
	defer c.shutdown()

	oldLeader := c.checkOneLeader()
	oldTerm, _ := c.raft(oldLeader).GetState()

	c.disconnect(oldLeader)

	newLeader := c.checkOneLeader()
	if newLeader == oldLeader {
		t.Fatalf("partitioned-away leader should not still be considered leader")
	}
	newTerm, _ := c.raft(newLeader).GetState()
	if newTerm <= oldTerm {
		t.Fatalf("expected new term > old term, got %d <= %d", newTerm, oldTerm)
	}

	c.connect(oldLeader)

	c.waitUntil(2*time.Second, func() bool {
		_, isLeader := c.raft(oldLeader).GetState()
		return !isLeader
	}, "old leader %d never stepped down after reconnecting", oldLeader)

	// And the cluster should settle back on a single, unambiguous leader.
	c.checkOneLeader()
}
