// Command demo boots a small in-process Raft cluster and walks through
// leader election, log replication, and failover, printing what's
// happening at each step. It exists to make the library's behavior
// visible without reading the tests; see the raft package's test suite
// for the actual correctness evidence.
package main

import (
	"fmt"
	"time"

	"github.com/ErenYeager1836/miniraft/raft"
)

const numNodes = 3

func main() {
	fmt.Println("==========================================================")
	fmt.Println(" miniraft demo: 3-node Raft cluster, in one process")
	fmt.Println("==========================================================")

	net := raft.NewNetwork()
	peers := []int{0, 1, 2}

	nodes := make([]*raft.Raft, numNodes)
	applyChs := make([]chan raft.ApplyMsg, numNodes)
	applied := make([]map[string]string, numNodes) // crude per-node view of "last value written"

	for i := 0; i < numNodes; i++ {
		applyChs[i] = make(chan raft.ApplyMsg, 100)
		applied[i] = make(map[string]string)
		nodes[i] = raft.Make(i, peers, net, raft.MakePersister(), applyChs[i])

		go func(id int) {
			for msg := range applyChs[id] {
				if !msg.CommandValid {
					continue
				}
				if s, ok := msg.Command.(string); ok {
					applied[id][fmt.Sprintf("idx-%d", msg.CommandIndex)] = s
				}
			}
		}(i)
	}

	fmt.Println("[*] Waiting for leader election (randomized timeouts)...")
	time.Sleep(900 * time.Millisecond)

	leader := -1
	for i, n := range nodes {
		term, isLeader := n.GetState()
		fmt.Printf("    node %d: role=%-9s term=%d\n", i, n.GetRole(), term)
		if isLeader {
			leader = i
		}
	}
	if leader == -1 {
		fmt.Println("[!] no leader elected, exiting")
		return
	}
	fmt.Printf("\n[+] leader elected: node %d\n", leader)

	fmt.Println("\n[*] submitting 3 commands through the leader...")
	writes := []string{"SET cluster_id=us-east-1", "SET max_shards=64", "SET status=healthy"}
	var lastIdx int
	for _, w := range writes {
		idx, _, ok := nodes[leader].Submit(w)
		if !ok {
			fmt.Printf("    [!] submit failed, leadership changed mid-demo\n")
			break
		}
		fmt.Printf("    submitted %q at index %d\n", w, idx)
		lastIdx = idx
	}

	time.Sleep(500 * time.Millisecond)
	fmt.Println("\n[*] state as seen by each node's apply loop:")
	for i := 0; i < numNodes; i++ {
		fmt.Printf("    node %d: idx-%d = %q\n", i, lastIdx, applied[i][fmt.Sprintf("idx-%d", lastIdx)])
	}

	fmt.Printf("\n[!] killing the leader (node %d) to demonstrate failover...\n", leader)
	nodes[leader].Kill()

	fmt.Println("[*] waiting for the remaining nodes to elect a new leader...")
	time.Sleep(900 * time.Millisecond)

	newLeader := -1
	for i, n := range nodes {
		if i == leader {
			continue
		}
		term, isLeader := n.GetState()
		fmt.Printf("    node %d: role=%-9s term=%d\n", i, n.GetRole(), term)
		if isLeader {
			newLeader = i
		}
	}
	if newLeader != -1 {
		fmt.Printf("\n[+] failover complete: new leader is node %d\n", newLeader)
	} else {
		fmt.Println("\n[!] no new leader yet (try increasing the sleep above)")
	}

	for i := 0; i < numNodes; i++ {
		if i != leader {
			nodes[i].Kill()
		}
	}
	fmt.Println("==========================================================")
}
