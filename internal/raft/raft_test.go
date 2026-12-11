package raft

import "testing"

func newTestNode(t *testing.T, id NodeID) Node {
	t.Helper()
	n, e := NewNode(Config{ID: id, Peers: []NodeID{1, 2, 3}, ElectionTick: 3, HeartbeatTick: 1})
	if e != nil {
		t.Fatal(e)
	}
	return n
}
func deliver(nodes map[NodeID]Node) {
	for again := true; again; {
		again = false
		for _, n := range nodes {
			r := n.Ready()
			for _, m := range r.Messages {
				if target := nodes[m.To]; target != nil {
					if e := target.Step(m); e != nil {
						panic(e)
					}
					again = true
				}
			}
			n.Advance()
		}
	}
}

// TestLeaderElectionAndReplication checks one majority election is enough to replicate
// and commit a command. No wall clock, no goroutines.
func TestLeaderElectionAndReplication(t *testing.T) {
	ns := map[NodeID]Node{1: newTestNode(t, 1), 2: newTestNode(t, 2), 3: newTestNode(t, 3)}
	for i := 0; i < 3; i++ {
		ns[1].Tick()
	}
	deliver(ns)
	if e := ns[1].Propose([]byte("x")); e != nil {
		t.Fatal(e)
	}
	deliver(ns)
	for id, n := range ns {
		state := n.(*node)
		if state.log.committed != 1 {
			t.Fatalf("node %d did not commit proposal", id)
		}
	}
}

// TestFigure8CommitRule proves a leader cannot commit an old-term entry solely because
// replicas have it. The current-term check is Raft §5.4.2's protection against Figure 8.
func TestFigure8CommitRule(t *testing.T) {
	n := newTestNode(t, 1).(*node)
	n.role = Leader
	n.term = 2
	n.log.entries = []Entry{{}, {Index: 1, Term: 1, Data: []byte("old")}}
	n.match = map[NodeID]uint64{1: 1, 2: 1, 3: 0}
	n.advanceCommit()
	if n.log.committed != 0 {
		t.Fatalf("prior-term entry committed: %d", n.log.committed)
	}
}

// TestFigure8UnsafeCommitWouldBeOverwritten runs the 5-server scenario from Raft §5.4.2
// Figure 8 through real Step() calls (vote freshness, AppendEntries truncation, the
// advanceCommit term guard). An entry on 3 of 5 nodes still gets overwritten, because the
// leader that replicated it never committed an entry from its own term. Only the starting
// log/term states are hand-set, as in TestFigure8CommitRule.
//
// Mapping to the paper's figure:
//   - n1 = S1: leader at term 2, appends "b" at index 2, replicates to n2 only, crashes.
//   - n2 = S2: has "b". Wins a real election at term 3 (fresher log than n3/n4), replicates
//     "b" to n3 and n4, crashes before committing anything from term 3.
//   - n5 = S5: stands in for a brief earlier leader (term 4) that appended a conflicting
//     "z" at index 2 and crashed, so it starts pre-set.
//   - n5 then wins a real election over n3/n4 (higher last term) and overwrites "b" with
//     "z" via a real AppendEntries.
func TestFigure8UnsafeCommitWouldBeOverwritten(t *testing.T) {
	peers := []NodeID{1, 2, 3, 4, 5}
	newN := func(id NodeID) *node {
		n, err := NewNode(Config{ID: id, Peers: peers, ElectionTick: 3, HeartbeatTick: 1})
		if err != nil {
			t.Fatal(err)
		}
		return n.(*node)
	}
	n1, n2, n3, n4, n5 := newN(1), newN(2), newN(3), newN(4), newN(5)

	base := Entry{Index: 1, Term: 1, Data: []byte("a")}
	for _, n := range []*node{n1, n2, n3, n4, n5} {
		n.log.entries = []Entry{{}, base}
		n.log.committed = 1
	}

	// n1: leader at term 2, appends "b" at index 2, replicates to n2 only.
	n1.role, n1.term = Leader, 2
	unsafeEntry := Entry{Index: 2, Term: 2, Data: []byte("b")}
	n1.log.entries = append(n1.log.entries, unsafeEntry)
	if err := n2.Step(Message{Type: MsgAppend, From: 1, To: 2, Term: 2, Index: 1, LogTerm: 1, Commit: 1, Entries: []Entry{unsafeEntry}}); err != nil {
		t.Fatal(err)
	}
	n2.Advance()
	// n1 crashes here and takes no further part.

	// n5: the brief term-4 leader that appended a conflicting entry and crashed. Set up
	// directly instead of played out.
	n5.term = 4
	n5.log.entries = []Entry{{}, base, {Index: 2, Term: 4, Data: []byte("z")}}

	// n2 wins a real election at term 3. n3/n4's logs (index1:term1) are staler than n2's
	// (index2:term2), so handleVote must grant. n5 stays isolated: its higher raw term would
	// reset any candidate that hears from it, even through a rejection.
	n2.startElection()
	active := map[NodeID]Node{2: n2, 3: n3, 4: n4}
	deliver(active)
	if n2.role != Leader || n2.term != 3 {
		t.Fatalf("n2 did not win the election: role=%v term=%d", n2.role, n2.term)
	}

	// n2 replicates "b" to n3 and n4 (not n5, whose log conflicts at index 2). Match counts
	// n2=2, n3=2, n4=2, a majority of 5.
	replicate := map[NodeID]Node{2: n2, 3: n3, 4: n4}
	deliver(replicate)
	if got := []uint64{n2.match[2], n2.match[3], n2.match[4]}; got[0] != 2 || got[1] != 2 || got[2] != 2 {
		t.Fatalf("expected n2, n3, n4 all matched at index 2, got %v", got)
	}

	// The naive rule this guard exists to forbid: majority-replicated, so "committed".
	matched := 0
	for _, id := range peers {
		if n2.match[id] >= 2 {
			matched++
		}
	}
	if matched < len(n2.peers)/2+1 {
		t.Fatalf("test setup is wrong: expected a real majority to have index 2, only %d/%d do", matched, len(n2.peers)/2+1)
	}

	// Entry 2 is on a majority but its term (2) isn't n2's (3), so advanceCommit must refuse it.
	if n2.log.committed != 1 {
		t.Fatalf("advanceCommit committed a prior-term entry despite the Figure-8 guard: committed=%d", n2.log.committed)
	}
	// n2 crashes here, never having committed anything from term 3.

	// n5 campaigns. Its last entry (index2:term4) beats n3/n4's (index2:term2) on freshness,
	// so they vote for it even though they hold the more-replicated data.
	n5.startElection()
	remaining := map[NodeID]Node{3: n3, 4: n4, 5: n5}
	deliver(remaining)
	if n5.role != Leader {
		t.Fatalf("n5 did not win the second election: role=%v term=%d", n5.role, n5.term)
	}

	// "b" was on a majority and is now gone from n3's log, overwritten by n5's "z".
	got, ok := n3.log.term(2)
	if !ok || got != 4 {
		t.Fatalf("expected n3's index 2 to have been overwritten to term 4, got term=%d ok=%v", got, ok)
	}
	if string(n3.log.entries[2].Data) != "z" {
		t.Fatalf("expected n3 index 2 to now read %q, got %q -- \"b\" survived, contradicting the scenario", "z", n3.log.entries[2].Data)
	}
}

// TestDelayedPreVoteResponseCannotRestartLeader checks pre-vote replies count only during
// an active pre-vote round. Otherwise a late reply could start an election after leadership
// is established and disrupt a healthy cluster.
func TestDelayedPreVoteResponseCannotRestartLeader(t *testing.T) {
	n := newTestNode(t, 1).(*node)
	n.role = Leader
	n.term = 4
	n.votes = map[NodeID]bool{1: true}
	if err := n.Step(Message{Type: MsgPreVoteResp, From: 2, To: 1, Term: 4}); err != nil {
		t.Fatal(err)
	}
	if n.role != Leader || n.term != 4 {
		t.Fatalf("delayed pre-vote changed leader to role=%v term=%d", n.role, n.term)
	}
}
