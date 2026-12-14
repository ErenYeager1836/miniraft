package raft

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// Timing. Election timeouts are randomized on every use, per §5.2 of the
// Raft paper, to make split votes rare. These values are deliberately
// generous (wider than the paper's illustrative 150-300ms) because this
// implementation is exercised under `go test -race`, which can slow
// goroutine scheduling down considerably; generous timeouts are what
// keep the test suite from being flaky on a loaded CI machine while
// still finishing in a few seconds per test.
const (
	minElectionTimeout  = 300 * time.Millisecond
	electionTimeoutFuzz = 300 * time.Millisecond // actual timeout is in [min, min+fuzz)
	heartbeatInterval   = 75 * time.Millisecond
)

// Raft implements one server's state in a Raft cluster. All exported
// methods are safe for concurrent use.
type Raft struct {
	mu        sync.Mutex
	id        int
	peers     []int // ids of every server in the cluster, including this one
	net       *Network
	persister *Persister
	applyCh   chan ApplyMsg
	doneCh    chan struct{}

	// --- Persistent state (Figure 2) ---
	// Mutations to these three fields must be followed by persistLocked
	// before the mutating RPC/call returns or has any other observable
	// effect (e.g. before a vote reply is sent, or before a candidate's
	// RequestVote RPCs go out).
	currentTerm int
	votedFor    int        // -1 if none
	log         []LogEntry // log[0] is a sentinel {Term:0, Index:0}; log[i].Index == i always, since this implementation never compacts the log (see README "Non-Goals").

	// --- Volatile state on all servers ---
	commitIndex     int
	lastApplied     int
	role            Role
	electionResetAt time.Time

	// --- Volatile state on leaders, reinitialized after every election ---
	nextIndex  map[int]int
	matchIndex map[int]int
	// kick holds one channel per peer, buffered to size 1. Sending on it
	// (without blocking) asks that peer's replicator goroutine to send an
	// AppendEntries as soon as it is free. Several kicks while an RPC is
	// in flight collapse into one, so a burst of Submits costs one RPC
	// per peer, not one per command.
	kick map[int]chan struct{}

	dead int32 // set via atomic; true once Kill has been called

	applyCond *sync.Cond // signaled when commitIndex advances or Kill is called
}

// Make creates a Raft server with the given id among the given peer ids
// (which must include id itself), wires it into net, and recovers any
// persisted state from persister. It starts the background goroutines
// that drive elections, heartbeats, and delivery of committed entries on
// applyCh, then returns immediately.
func Make(id int, peers []int, net *Network, persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{
		id:              id,
		peers:           append([]int(nil), peers...),
		net:             net,
		persister:       persister,
		applyCh:         applyCh,
		doneCh:          make(chan struct{}),
		votedFor:        -1,
		log:             []LogEntry{{Term: 0, Index: 0}},
		role:            Follower,
		electionResetAt: time.Now(),
		nextIndex:       make(map[int]int),
		matchIndex:      make(map[int]int),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.readPersist(persister.ReadRaftState())
	net.AddServer(id, rf)

	go rf.electionTicker()
	go rf.applier()
	return rf
}

func init() {
	// Command values are persisted (and travel through the simulated
	// network) inside an interface{} field, which gob requires concrete
	// types to be registered for. These cover the primitive command
	// types used by this package's own tests; a service built on top of
	// Raft with its own command type (e.g. a KV store's Op struct) must
	// register that type itself, the same way callers of encoding/gob
	// always must.
	gob.Register(0)
	gob.Register("")
}

// ---- persistence ----

type persistentState struct {
	CurrentTerm int
	VotedFor    int
	Log         []LogEntry
}

// persistLocked saves currentTerm, votedFor, and log. Callers must hold
// rf.mu. It must be called after every mutation to those three fields,
// before the mutation is allowed to affect any reply or further action.
func (rf *Raft) persistLocked() {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(persistentState{rf.currentTerm, rf.votedFor, rf.log}); err != nil {
		panic("raft: failed to encode persistent state: " + err.Error())
	}
	rf.persister.SaveRaftState(buf.Bytes())
}

func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		return
	}
	var ps persistentState
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&ps); err != nil {
		// No valid prior state (e.g. first boot wrote nothing usable);
		// start fresh rather than crash.
		return
	}
	rf.currentTerm = ps.CurrentTerm
	rf.votedFor = ps.VotedFor
	rf.log = ps.Log
}

// ---- small helpers (caller must hold rf.mu) ----

func (rf *Raft) lastLogIndexLocked() int { return rf.log[len(rf.log)-1].Index }
func (rf *Raft) lastLogTermLocked() int  { return rf.log[len(rf.log)-1].Term }

func (rf *Raft) killed() bool { return atomic.LoadInt32(&rf.dead) == 1 }

// ---- public API ----

// GetState returns the server's current term and whether it believes
// itself to be the leader.
func (rf *Raft) GetState() (term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == Leader
}

// Role reports the server's current role (Follower/Candidate/Leader).
func (rf *Raft) GetRole() Role {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.role
}

// ID returns this server's id.
func (rf *Raft) ID() int { return rf.id }

// Submit appends command to the leader's log and returns the index and
// term it was (tentatively) assigned, plus whether this server is
// currently the leader. The command is not guaranteed committed until
// it is observed on applyCh with a matching index; a leader can lose an
// election before that happens, in which case the entry may be
// overwritten and never applied.
func (rf *Raft) Submit(command interface{}) (index, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.killed() || rf.role != Leader {
		return -1, -1, false
	}
	index = rf.lastLogIndexLocked() + 1
	term = rf.currentTerm
	rf.log = append(rf.log, LogEntry{Term: term, Index: index, Command: command})
	rf.persistLocked()
	rf.kickPeersLocked() // replicate now instead of waiting for the next heartbeat
	return index, term, true
}

// Kill stops the server's background goroutines and detaches it from
// the network, simulating a crash. It is idempotent and safe to call
// multiple times or concurrently with anything else.
func (rf *Raft) Kill() {
	if !atomic.CompareAndSwapInt32(&rf.dead, 0, 1) {
		return
	}
	close(rf.doneCh)
	rf.mu.Lock()
	rf.applyCond.Broadcast()
	rf.mu.Unlock()
	rf.net.RemoveServer(rf.id)
}

// ---- election ----

func (rf *Raft) electionTicker() {
	for {
		timeout := minElectionTimeout + time.Duration(rand.Int63n(int64(electionTimeoutFuzz)))
		select {
		case <-rf.doneCh:
			return
		case <-time.After(timeout):
		}

		rf.mu.Lock()
		shouldStart := rf.role != Leader && time.Since(rf.electionResetAt) >= timeout
		rf.mu.Unlock()

		if shouldStart {
			rf.startElection()
		}
	}
}

func (rf *Raft) startElection() {
	rf.mu.Lock()
	if rf.killed() || rf.role == Leader {
		rf.mu.Unlock()
		return
	}
	rf.role = Candidate
	rf.currentTerm++
	rf.votedFor = rf.id
	rf.electionResetAt = time.Now()
	rf.persistLocked()

	term := rf.currentTerm
	lastIdx := rf.lastLogIndexLocked()
	lastTerm := rf.lastLogTermLocked()
	peers := append([]int(nil), rf.peers...)
	rf.mu.Unlock()

	var votes int32 = 1 // vote for self
	majority := len(peers)/2 + 1

	for _, p := range peers {
		if p == rf.id {
			continue
		}
		go func(peer int) {
			args := RequestVoteArgs{Term: term, CandidateID: rf.id, LastLogIndex: lastIdx, LastLogTerm: lastTerm}
			reply, ok := rf.net.SendRequestVote(rf.id, peer, &args)
			if !ok {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.killed() {
				return
			}
			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				return
			}
			if rf.role != Candidate || rf.currentTerm != term {
				return // stale reply from an election we're no longer running
			}
			if reply.VoteGranted {
				votes++
				if int(votes) >= majority {
					rf.becomeLeaderLocked()
				}
			}
		}(p)
	}
}

// becomeLeaderLocked transitions a candidate to leader for the term it
// is currently running an election in. Caller holds rf.mu. It is
// idempotent: once role != Candidate it is a no-op, which matters
// because multiple vote-counting goroutines can each independently
// observe a majority.
func (rf *Raft) becomeLeaderLocked() {
	if rf.role != Candidate {
		return
	}
	rf.role = Leader
	last := rf.lastLogIndexLocked()
	term := rf.currentTerm
	stop := make(chan struct{})
	rf.kick = make(map[int]chan struct{})
	for _, p := range rf.peers {
		rf.nextIndex[p] = last + 1
		rf.matchIndex[p] = 0
		if p != rf.id {
			ch := make(chan struct{}, 1)
			rf.kick[p] = ch
			go rf.replicator(term, p, ch, stop)
		}
	}
	go rf.heartbeatLoop(term, stop)
}

// kickPeersLocked wakes every peer's replicator without blocking.
// Caller holds rf.mu and must be the leader.
func (rf *Raft) kickPeersLocked() {
	for _, ch := range rf.kick {
		select {
		case ch <- struct{}{}:
		default: // a kick is already pending; it will pick up this change too
		}
	}
}

// becomeFollowerLocked reverts to Follower and adopts term as the new
// currentTerm, clearing any vote cast in an earlier term. Caller holds
// rf.mu.
func (rf *Raft) becomeFollowerLocked(term int) {
	rf.role = Follower
	rf.currentTerm = term
	rf.votedFor = -1
	rf.electionResetAt = time.Now()
	rf.persistLocked()
}

// ---- RPC handlers ----

// RequestVote implements the receiver side of the RequestVote RPC
// (Figure 2), including the §5.2 term rule and the §5.4.1 election
// restriction (a candidate only gets a vote if its log is at least as
// up to date as the voter's).
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.killed() {
		reply.Term, reply.VoteGranted = rf.currentTerm, false
		return
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	}

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if args.Term < rf.currentTerm {
		return
	}

	myLastIdx, myLastTerm := rf.lastLogIndexLocked(), rf.lastLogTermLocked()
	upToDate := args.LastLogTerm > myLastTerm ||
		(args.LastLogTerm == myLastTerm && args.LastLogIndex >= myLastIdx)

	if (rf.votedFor == -1 || rf.votedFor == args.CandidateID) && upToDate {
		rf.votedFor = args.CandidateID
		rf.electionResetAt = time.Now()
		rf.persistLocked()
		reply.VoteGranted = true
	}
}

// AppendEntries implements the receiver side of the AppendEntries RPC
// (Figure 2), used for both heartbeats (empty Entries) and log
// replication, plus the ConflictTerm/ConflictIndex fast-backtracking
// extension described in types.go.
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.ConflictTerm, reply.ConflictIndex = -1, -1

	if rf.killed() {
		reply.Term, reply.Success = rf.currentTerm, false
		return
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	}

	reply.Term = rf.currentTerm
	reply.Success = false

	if args.Term < rf.currentTerm {
		return
	}

	// args.Term == rf.currentTerm: this is a legitimate leader for our
	// current term. Reset the election timer and make sure we're a
	// follower (covers a candidate that just lost the election).
	rf.electionResetAt = time.Now()
	rf.role = Follower

	lastIdx := rf.lastLogIndexLocked()
	if args.PrevLogIndex > lastIdx {
		reply.ConflictIndex = lastIdx + 1
		return
	}
	if rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		conflictTerm := rf.log[args.PrevLogIndex].Term
		reply.ConflictTerm = conflictTerm
		idx := args.PrevLogIndex
		for idx > 0 && rf.log[idx-1].Term == conflictTerm {
			idx--
		}
		reply.ConflictIndex = idx
		return
	}

	for i, entry := range args.Entries {
		pos := args.PrevLogIndex + 1 + i
		if pos <= lastIdx {
			if rf.log[pos].Term != entry.Term {
				rf.log = append(rf.log[:pos:pos], entry)
				lastIdx = pos
			}
		} else {
			rf.log = append(rf.log, entry)
			lastIdx = pos
		}
	}
	rf.persistLocked()
	reply.Success = true

	// Figure 2: commitIndex = min(leaderCommit, index of last new entry).
	// Only the prefix up to PrevLogIndex+len(Entries) is known to match
	// the leader's log. Anything after it may be a stale entry from an
	// older term that this RPC never checked, so it must not be
	// committed even if our log happens to be long enough.
	if args.LeaderCommit > rf.commitIndex {
		newCommit := args.LeaderCommit
		if lastNew := args.PrevLogIndex + len(args.Entries); newCommit > lastNew {
			newCommit = lastNew
		}
		if newCommit > rf.commitIndex {
			rf.commitIndex = newCommit
			rf.applyCond.Signal()
		}
	}
}

// ---- leader: heartbeats & replication ----

// heartbeatLoop kicks every replicator once per heartbeatInterval, so a
// follower hears from the leader at least that often even when there is
// nothing new to send. When this server stops being leader of term, it
// closes stop, which ends that term's replicators.
func (rf *Raft) heartbeatLoop(term int, stop chan struct{}) {
	defer close(stop)
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	for {
		rf.mu.Lock()
		stillLeader := !rf.killed() && rf.role == Leader && rf.currentTerm == term
		if stillLeader {
			rf.kickPeersLocked()
		}
		rf.mu.Unlock()
		if !stillLeader {
			return
		}

		select {
		case <-rf.doneCh:
			return
		case <-ticker.C:
		}
	}
}

// replicator owns all AppendEntries traffic from this leader to one peer
// for one term. It sends one RPC at a time: whenever it is kicked (by a
// heartbeat tick, a Submit, or the commit index advancing), and again
// straight away after a rejected RPC moved nextIndex back.
func (rf *Raft) replicator(term, peer int, kick <-chan struct{}, stop <-chan struct{}) {
	for {
		select {
		case <-rf.doneCh:
			return
		case <-stop:
			return
		case <-kick:
		}
		for rf.replicateToPeer(term, peer) {
		}
	}
}

// replicateToPeer sends one AppendEntries RPC to peer carrying whatever
// log suffix peer is believed to be missing (or none, for a pure
// heartbeat), and processes the reply: advancing matchIndex/nextIndex
// and the commit index on success, or backtracking nextIndex on
// failure. It returns true when the peer rejected the RPC and nextIndex
// moved back, meaning another attempt should be sent right away.
func (rf *Raft) replicateToPeer(term, peer int) (retry bool) {
	rf.mu.Lock()
	if rf.killed() || rf.role != Leader || rf.currentTerm != term {
		rf.mu.Unlock()
		return false
	}
	nextIdx := rf.nextIndex[peer]
	if nextIdx < 1 {
		nextIdx = 1
	}
	lastIdx := rf.lastLogIndexLocked()
	prevIdx := nextIdx - 1
	if prevIdx > lastIdx {
		prevIdx = lastIdx
	}
	prevTerm := rf.log[prevIdx].Term

	var entries []LogEntry
	if lastIdx >= nextIdx {
		entries = append([]LogEntry(nil), rf.log[nextIdx:]...)
	}
	args := AppendEntriesArgs{
		Term:         term,
		LeaderID:     rf.id,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}
	rf.mu.Unlock()

	reply, ok := rf.net.SendAppendEntries(rf.id, peer, &args)
	if !ok {
		return false // dropped or unreachable; the next heartbeat retries
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.killed() {
		return false
	}
	if reply.Term > rf.currentTerm {
		rf.becomeFollowerLocked(reply.Term)
		return false
	}
	if rf.role != Leader || rf.currentTerm != term {
		return false // stale reply; we're no longer leader of the term that sent it
	}

	if reply.Success {
		newMatch := args.PrevLogIndex + len(args.Entries)
		if newMatch > rf.matchIndex[peer] {
			rf.matchIndex[peer] = newMatch
		}
		if newMatch+1 > rf.nextIndex[peer] {
			rf.nextIndex[peer] = newMatch + 1
		}
		rf.advanceCommitIndexLocked()
		return false
	}

	if reply.ConflictTerm == -1 {
		rf.nextIndex[peer] = reply.ConflictIndex
	} else {
		idx := -1
		for i := prevIdx; i >= 1; i-- {
			if rf.log[i].Term == reply.ConflictTerm {
				idx = i
				break
			}
		}
		if idx != -1 {
			rf.nextIndex[peer] = idx + 1
		} else {
			rf.nextIndex[peer] = reply.ConflictIndex
		}
	}
	if rf.nextIndex[peer] < 1 {
		rf.nextIndex[peer] = 1
	}
	return true
}

// advanceCommitIndexLocked implements the §5.3/5.4.2 commit rule: an
// entry is committed once it is stored on a majority of servers AND it
// was created in the leader's current term (entries from older terms
// are never committed directly by counting replicas -- only ever as a
// side effect of a later, current-term entry being committed, per the
// Figure 8 scenario in the paper). Caller holds rf.mu and must be the
// leader.
func (rf *Raft) advanceCommitIndexLocked() {
	majority := len(rf.peers)/2 + 1
	for n := rf.lastLogIndexLocked(); n > rf.commitIndex; n-- {
		if rf.log[n].Term != rf.currentTerm {
			continue
		}
		count := 1 // ourselves
		for _, p := range rf.peers {
			if p != rf.id && rf.matchIndex[p] >= n {
				count++
			}
		}
		if count >= majority {
			rf.commitIndex = n
			rf.applyCond.Signal()
			rf.kickPeersLocked() // tell followers now, so they apply without waiting a heartbeat
			return               // everything <= n is implied committed too; apply loop walks forward from lastApplied
		}
	}
}

// ---- applying committed entries ----

func (rf *Raft) applier() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for {
		select {
		case <-rf.doneCh:
			return
		default:
		}
		if rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
			continue
		}
		rf.lastApplied++
		entry := rf.log[rf.lastApplied]
		msg := ApplyMsg{CommandValid: true, Command: entry.Command, CommandIndex: entry.Index, CommandTerm: entry.Term}

		rf.mu.Unlock()
		select {
		case rf.applyCh <- msg:
		case <-rf.doneCh:
			rf.mu.Lock()
			return
		}
		rf.mu.Lock()
	}
}
