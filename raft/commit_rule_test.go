package raft

import "testing"

// TestFollowerCommitIgnoresUnverifiedSuffix checks the last rule of the
// AppendEntries receiver in Figure 2: a follower sets
// commitIndex = min(leaderCommit, index of last new entry), not
// min(leaderCommit, its own last log index).
//
// The follower below holds a stale entry at index 3 from term 2. The
// term-3 leader has committed its own, different entry at index 3, and
// sends a heartbeat that only proves the follower's log matches up to
// index 2. Committing up to the follower's last index would commit the
// stale entry, so two servers would apply different commands at index 3.
func TestFollowerCommitIgnoresUnverifiedSuffix(t *testing.T) {
	net := NewNetwork()
	rf := Make(1, []int{0, 1}, net, MakePersister(), make(chan ApplyMsg, 10))
	defer rf.Kill()

	rf.mu.Lock()
	rf.currentTerm = 3
	rf.log = []LogEntry{
		{Term: 0, Index: 0},
		{Term: 1, Index: 1, Command: "a"},
		{Term: 1, Index: 2, Command: "b"},
		{Term: 2, Index: 3, Command: "stale"},
	}
	rf.mu.Unlock()

	var reply AppendEntriesReply
	rf.AppendEntries(&AppendEntriesArgs{
		Term:         3,
		LeaderID:     0,
		PrevLogIndex: 2,
		PrevLogTerm:  1,
		Entries:      nil,
		LeaderCommit: 3,
	}, &reply)

	if !reply.Success {
		t.Fatalf("heartbeat with a matching prefix was rejected: %+v", reply)
	}
	rf.mu.Lock()
	commit := rf.commitIndex
	rf.mu.Unlock()
	if commit != 2 {
		t.Fatalf("commitIndex = %d, want 2: the entry at index 3 was never checked against the leader's log", commit)
	}
}
