// Package raft implements the core of the Raft consensus algorithm as
// described in Diego Ongaro and John Ousterhout's paper "In Search of an
// Understandable Consensus Algorithm" (the "Raft paper").
//
// See the repository README for the parts of the protocol this package
// implements and the parts it deliberately leaves out (log compaction /
// snapshotting, dynamic cluster membership changes).
package raft

// Role is the state a server occupies in the Figure 4 state diagram of
// the Raft paper.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// LogEntry is one entry of a Raft replicated log. Index is stored
// explicitly (rather than only being implied by slice position) because
// this makes the rest of the code's intent clearer, even though today
// index always equals the entry's position in Raft.log (position 0 is a
// sentinel; see raft.go) since this implementation never compacts the
// log.
type LogEntry struct {
	Term    int
	Index   int
	Command interface{}
}

// ApplyMsg is delivered on the channel passed to Make once a log entry
// has been committed by a majority of the cluster and is safe for the
// service sitting above Raft to apply to its state machine.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int
	CommandTerm  int
}

// RequestVoteArgs / RequestVoteReply implement the RequestVote RPC from
// Figure 2 of the Raft paper.
type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// AppendEntriesArgs / AppendEntriesReply implement the AppendEntries RPC
// from Figure 2. An empty Entries slice is used as the heartbeat.
type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool

	// ConflictTerm/ConflictIndex let a leader jump nextIndex back in a
	// single round trip instead of decrementing it one entry at a time
	// after every rejected AppendEntries. This optimization is discussed
	// in the Raft paper's extended treatment of log backtracking and is
	// standard practice in real implementations; it is not required for
	// correctness, only for making recovery fast.
	//
	// ConflictTerm == -1 means the follower's log is simply too short
	// (shorter than PrevLogIndex); otherwise it is the term of the
	// entry the follower has at PrevLogIndex, and ConflictIndex is the
	// first index in the follower's log that holds that term.
	ConflictTerm  int
	ConflictIndex int
}
