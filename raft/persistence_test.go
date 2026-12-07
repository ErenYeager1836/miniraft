package raft

import (
	"testing"
	"time"
)

// snapshotRaftState grabs a consistent copy of the three fields the
// Raft paper requires to be persisted (Figure 2: currentTerm, votedFor,
// log), for comparing before/after a simulated restart.
func snapshotRaftState(rf *Raft) (term, votedFor int, log []LogEntry) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	out := make([]LogEntry, len(rf.log))
	copy(out, rf.log)
	return rf.currentTerm, rf.votedFor, out
}

// TestPersistenceAcrossRestart verifies that currentTerm, votedFor, and
// the log survive a simulated crash+restart (a fresh *Raft constructed
// over the same Persister), and that the restarted server rejoins the
// cluster and keeps working.
func TestPersistenceAcrossRestart(t *testing.T) {
	c := newTestCluster(t, 3)
	defer c.shutdown()

	leader := c.checkOneLeader()
	c.submitAndWait(leader, "persist-1", 2*time.Second)
	idx2 := c.submitAndWait(leader, "persist-2", 2*time.Second)

	follower := -1
	for i := 0; i < 3; i++ {
		if i != leader {
			follower = i
			break
		}
	}
	c.waitUntil(2*time.Second, func() bool {
		return c.isApplied(follower, idx2, "persist-2")
	}, "follower %d never caught up before crash", follower)

	beforeTerm, beforeVoted, beforeLog := snapshotRaftState(c.raft(follower))
	if len(beforeLog) < 3 { // sentinel + 2 submitted entries
		t.Fatalf("expected follower log to hold at least 3 entries before crash, got %d", len(beforeLog))
	}
	if size := c.persisters[follower].RaftStateSize(); size == 0 {
		t.Fatalf("expected non-empty persisted state before crash")
	}

	c.crash(follower)
	c.restart(follower)

	afterTerm, afterVoted, afterLog := snapshotRaftState(c.raft(follower))

	if afterTerm != beforeTerm {
		t.Fatalf("currentTerm not preserved across restart: before=%d after=%d", beforeTerm, afterTerm)
	}
	if afterVoted != beforeVoted {
		t.Fatalf("votedFor not preserved across restart: before=%d after=%d", beforeVoted, afterVoted)
	}
	if len(afterLog) != len(beforeLog) {
		t.Fatalf("log length not preserved across restart: before=%d after=%d", len(beforeLog), len(afterLog))
	}
	for i := range beforeLog {
		if beforeLog[i] != afterLog[i] {
			t.Fatalf("log entry %d not preserved across restart: before=%+v after=%+v", i, beforeLog[i], afterLog[i])
		}
	}

	// The restarted server must keep participating correctly: a later
	// write must still reach it.
	newLeader := c.checkOneLeader()
	idx3 := c.submitAndWait(newLeader, "persist-3", 3*time.Second)
	c.waitUntil(3*time.Second, func() bool {
		return c.isApplied(follower, idx3, "persist-3")
	}, "restarted server %d never received a write made after it rejoined", follower)
}

// TestPersistenceSurvivesLeaderCrash checks the same guarantee for a
// server that was the *leader* at the time it crashed: its log (which
// is the cluster's most complete at that point) must come back intact.
func TestPersistenceSurvivesLeaderCrash(t *testing.T) {
	c := newTestCluster(t, 3)
	defer c.shutdown()

	leader := c.checkOneLeader()
	c.submitAndWait(leader, "leader-persist", 2*time.Second)

	beforeTerm, _, beforeLog := snapshotRaftState(c.raft(leader))

	c.crash(leader)
	c.restart(leader)

	afterTerm, _, afterLog := snapshotRaftState(c.raft(leader))
	if afterTerm != beforeTerm || len(afterLog) != len(beforeLog) {
		t.Fatalf("former leader's persisted state changed across restart: term %d->%d, loglen %d->%d",
			beforeTerm, afterTerm, len(beforeLog), len(afterLog))
	}
	for i := range beforeLog {
		if beforeLog[i] != afterLog[i] {
			t.Fatalf("former leader's log entry %d changed across restart: before=%+v after=%+v", i, beforeLog[i], afterLog[i])
		}
	}

	// A new leader must emerge (the restarted server rejoins as a
	// follower, not automatically as leader) and the cluster keeps
	// committing.
	newLeader := c.checkOneLeader()
	c.submitAndWait(newLeader, "after-leader-restart", 3*time.Second)
}
