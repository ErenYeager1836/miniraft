package raft

import "sync"

// Persister stands in for the durable, on-disk storage a production Raft
// server would use for its persistent state (currentTerm, votedFor, log).
// It is the seam that lets tests simulate a server "restarting": the same
// Persister instance is handed to a freshly constructed Raft, which must
// recover exactly the state the previous instance last saved before it
// was considered crashed.
//
// Deliberately NOT implemented: there is no SaveStateAndSnapshot /
// ReadSnapshot pair, because this package does not implement log
// compaction. See the README's "Non-Goals" section.
type Persister struct {
	mu        sync.Mutex
	raftState []byte
}

// MakePersister returns a new, empty Persister.
func MakePersister() *Persister {
	return &Persister{}
}

// SaveRaftState durably (for the lifetime of the process) stores the
// Raft server's persistent state. Raft calls this every time
// currentTerm, votedFor, or log changes, before the change is allowed to
// affect any RPC reply or be acted on further.
func (ps *Persister) SaveRaftState(state []byte) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.raftState = append([]byte(nil), state...)
}

// ReadRaftState returns the most recently saved state, or nil if none
// has been saved yet.
func (ps *Persister) ReadRaftState() []byte {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return append([]byte(nil), ps.raftState...)
}

// RaftStateSize reports the size in bytes of the saved state, which is
// useful for tests asserting that persistence actually happened.
func (ps *Persister) RaftStateSize() int {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return len(ps.raftState)
}
