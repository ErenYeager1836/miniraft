package raft

import (
	"math/rand"
	"sync"
	"time"
)

// rpcHandler is implemented by *Raft so that Network can deliver RPCs to
// it without either side depending on net/rpc, sockets, or any other
// real transport.
type rpcHandler interface {
	RequestVote(args *RequestVoteArgs, reply *RequestVoteReply)
	AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply)
}

// Network is an in-process, simulated unreliable network connecting a
// set of Raft servers. It exists so tests can exercise real failure
// modes -- dropped messages, delayed delivery, disconnects, and network
// partitions -- without opening real sockets. The general shape (a fake
// RPC layer purpose-built for testing Raft in a single process) is the
// same one used by teaching infrastructure such as MIT 6.824/6.5840's
// "labrpc", but this is an independent implementation written for this
// project, not a copy of that code.
type Network struct {
	mu           sync.Mutex
	handlers     map[int]rpcHandler
	disconnected map[int]bool
	// partitions, when non-nil, maps server id -> partition label. Two
	// servers can exchange RPCs only if both are connected AND (the map
	// is nil, meaning no partition is active, OR both ids map to the
	// same label).
	partitions map[int]int

	minDelay time.Duration
	maxDelay time.Duration
	dropRate float64 // probability in [0,1] that an otherwise-deliverable RPC is lost
}

// NewNetwork returns a Network with a small, realistic default latency
// and no packet loss or partitions.
func NewNetwork() *Network {
	return &Network{
		handlers:     make(map[int]rpcHandler),
		disconnected: make(map[int]bool),
		minDelay:     1 * time.Millisecond,
		maxDelay:     10 * time.Millisecond,
	}
}

// AddServer registers (or replaces) the RPC handler for id. Make calls
// this automatically; tests also call it indirectly when restarting a
// "crashed" server with a fresh *Raft.
func (n *Network) AddServer(id int, h rpcHandler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[id] = h
}

// RemoveServer detaches a server as if it crashed: no RPC can reach it
// or be attributed to it afterwards. This is what lets a crashed
// server's old goroutines become harmless -- once removed, the network
// will never again deliver to or accept a call from that id, so a fresh
// *Raft can safely take its place.
func (n *Network) RemoveServer(id int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.handlers, id)
}

// Disconnect makes id unreachable (and unable to reach anyone) without
// removing its handler, modeling a live server on a severed network
// link rather than a crash.
func (n *Network) Disconnect(id int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.disconnected[id] = true
}

// Connect reverses Disconnect.
func (n *Network) Connect(id int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.disconnected, id)
}

// SetPartition splits the given groups of server ids into mutually
// unreachable partitions. Servers omitted from every group remain in the
// default partition and can reach each other and nothing else. Call
// Heal to remove all partitioning.
func (n *Network) SetPartition(groups ...[]int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.partitions = make(map[int]int)
	for label, g := range groups {
		for _, id := range g {
			n.partitions[id] = label + 1
		}
	}
}

// Heal removes any active partition installed by SetPartition.
func (n *Network) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.partitions = nil
}

// SetDelay configures the random one-way delay applied to each
// successful RPC leg.
func (n *Network) SetDelay(min, max time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.minDelay, n.maxDelay = min, max
}

// SetDropRate configures the probability, in [0,1], that an otherwise
// deliverable RPC is silently lost in transit (simulating an unreliable
// network rather than a partition).
func (n *Network) SetDropRate(p float64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dropRate = p
}

func (n *Network) reachable(from, to int) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.disconnected[from] || n.disconnected[to] {
		return false
	}
	if n.partitions != nil && n.partitions[from] != n.partitions[to] {
		return false
	}
	_, ok1 := n.handlers[from]
	_, ok2 := n.handlers[to]
	return ok1 && ok2
}

func (n *Network) handlerFor(id int) (rpcHandler, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	h, ok := n.handlers[id]
	return h, ok
}

func (n *Network) randomDelay() time.Duration {
	n.mu.Lock()
	lo, hi := n.minDelay, n.maxDelay
	n.mu.Unlock()
	if hi <= lo {
		return lo
	}
	return lo + time.Duration(rand.Int63n(int64(hi-lo)))
}

func (n *Network) shouldDrop() bool {
	n.mu.Lock()
	p := n.dropRate
	n.mu.Unlock()
	return p > 0 && rand.Float64() < p
}

// call simulates sending one RPC from `from` to `to` and waiting for the
// handler to fill in a reply. It models: partitions/disconnects (checked
// both before sending and again before the reply is considered
// delivered, so a link cut mid-flight loses the reply exactly like a
// real network would), packet loss, and transit delay. deliver is given
// the resolved handler and must populate the caller's reply.
func (n *Network) call(from, to int, deliver func(h rpcHandler)) bool {
	if !n.reachable(from, to) {
		return false
	}
	if n.shouldDrop() {
		return false
	}
	time.Sleep(n.randomDelay())

	// The link may have been cut while the request was "in flight".
	if !n.reachable(from, to) {
		return false
	}
	h, ok := n.handlerFor(to)
	if !ok {
		return false
	}
	deliver(h)

	time.Sleep(n.randomDelay())
	// ...and the reply can be lost the same way on its way back.
	return n.reachable(from, to)
}

func cloneEntries(entries []LogEntry) []LogEntry {
	if entries == nil {
		return nil
	}
	out := make([]LogEntry, len(entries))
	copy(out, entries)
	return out
}

// SendRequestVote delivers a RequestVote RPC from `from` to `to` through
// the simulated network, returning the reply and whether it was
// delivered at all (false covers drops, disconnects, partitions, and
// crashed/unknown destinations -- a caller cannot and should not
// distinguish these, exactly as with a real RPC timeout).
func (n *Network) SendRequestVote(from, to int, args *RequestVoteArgs) (RequestVoteReply, bool) {
	argsCopy := *args
	var reply RequestVoteReply
	ok := n.call(from, to, func(h rpcHandler) {
		var r RequestVoteReply
		h.RequestVote(&argsCopy, &r)
		reply = r
	})
	return reply, ok
}

// SendAppendEntries delivers an AppendEntries RPC through the simulated
// network. The Entries slice is deep-copied before the call so that the
// sender's and receiver's logs never alias the same backing array.
func (n *Network) SendAppendEntries(from, to int, args *AppendEntriesArgs) (AppendEntriesReply, bool) {
	argsCopy := *args
	argsCopy.Entries = cloneEntries(args.Entries)
	var reply AppendEntriesReply
	ok := n.call(from, to, func(h rpcHandler) {
		var r AppendEntriesReply
		h.AppendEntries(&argsCopy, &r)
		reply = r
	})
	return reply, ok
}
