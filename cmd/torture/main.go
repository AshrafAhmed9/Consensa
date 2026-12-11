// Command torture runs a Raft cluster (internal/raft.Cluster, one process) under a fault
// schedule and prints the reads and writes a client saw, as JSON. harness/torture checks
// that history for linearizability.
//
// The schedule arrives on stdin as JSON from harness/torture/nemesis.py, so a seed replays
// the same faults.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/ashraf/consensa/internal/raft"
)

// fault is one entry of the schedule: at Step, cut Target off from the network. It matches nemesis.py.
type fault struct {
	Step   int    `json:"step"`
	Kind   string `json:"kind"`
	Target int    `json:"target"`
}

// operation is one read or write a client saw. It matches Operation in linearizability.py.
type operation struct {
	Invocation int     `json:"invocation"`
	Response   int     `json:"response"`
	Kind       string  `json:"kind"`
	Value      *string `json:"value"`
	Result     *string `json:"result"`
}

// report is the JSON printed at the end.
type report struct {
	History []operation `json:"history"`
}

func main() {
	nodeCount := flag.Int("nodes", 3, "cluster size")
	rounds := flag.Int("rounds", 30, "number of fault-eligible ticks to run")
	flag.Parse()

	var schedule []fault
	if err := json.NewDecoder(bufio.NewReader(os.Stdin)).Decode(&schedule); err != nil {
		fmt.Fprintf(os.Stderr, "torture: reading fault schedule from stdin: %v\n", err)
		os.Exit(1)
	}
	byStep := map[int]fault{}
	for _, f := range schedule {
		byStep[f.Step] = f
	}

	ids := make([]raft.NodeID, *nodeCount)
	for i := range ids {
		ids[i] = raft.NodeID(i + 1)
	}
	cluster, err := raft.NewCluster(ids)
	if err != nil {
		fatal(err)
	}

	// Elect a leader on a healthy network first.
	for i := 0; i < 3; i++ {
		if err := cluster.TickFiltered(alwaysDeliver); err != nil {
			fatal(err)
		}
	}

	var history []operation
	logical := 0
	for round := 0; round < *rounds; round++ {
		deliver := alwaysDeliver
		if f, ok := byStep[round]; ok {
			target := raft.NodeID(f.Target%(*nodeCount)) + 1
			// "partition" and "crash" both cut the target off from everyone for the round. A real crash
			// would also stop its clock; that isn't modeled.
			deliver = isolate(target)
		}
		if err := cluster.TickFiltered(deliver); err != nil {
			fatal(err)
		}

		leader, hasLeader := cluster.Leader()
		if !hasLeader {
			continue
		}
		// Propose via the leader even if the fault just isolated it, like a client would. No
		// quorum, so it must not commit.
		value := fmt.Sprintf("v%d", round)
		invokeAt := logical
		respondAt := logical + 1
		proposeErr := cluster.ProposeFiltered(leader, []byte(value), deliver)
		logical += 2
		// nil only means the leader appended to its own log (an isolated leader still accepts
		// proposals). Record the write only if it shows up applied on the leader.
		if proposeErr == nil {
			if applied := cluster.Applied(leader); len(applied) > 0 && string(applied[len(applied)-1]) == value {
				history = append(history, operation{Invocation: invokeAt, Response: respondAt, Kind: "write", Value: &value})
			}
		}

		// Read from the current leader, starting when the write finished. They overlap, so the
		// checker has real ordering to resolve (a sequential history is always linearizable).
		if readLeader, ok := cluster.Leader(); ok {
			applied := cluster.Applied(readLeader)
			var result *string
			if len(applied) > 0 {
				r := string(applied[len(applied)-1])
				result = &r
			}
			readInvoke := respondAt
			readRespond := logical
			history = append(history, operation{Invocation: readInvoke, Response: readRespond, Kind: "read", Result: result})
			logical++
		}
	}

	if err := json.NewEncoder(os.Stdout).Encode(report{History: history}); err != nil {
		fatal(err)
	}
}

// alwaysDeliver lets every message through.
func alwaysDeliver(raft.Message) bool { return true }

// isolate drops every message to or from target.
func isolate(target raft.NodeID) func(raft.Message) bool {
	return func(m raft.Message) bool { return m.From != target && m.To != target }
}

// fatal prints the error and exits.
func fatal(err error) {
	fmt.Fprintf(os.Stderr, "torture: %v\n", err)
	os.Exit(1)
}
