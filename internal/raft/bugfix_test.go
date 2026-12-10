package raft

import (
	"testing"

	"github.com/ashraf/consensa/internal/storage"
)

func sendTo(t *testing.T, to Node, msgs []Message, dest NodeID, typ MessageType) []Message {
	t.Helper()
	var out []Message
	for _, m := range msgs {
		if m.To == dest && m.Type == typ {
			if err := to.Step(m); err != nil {
				t.Fatal(err)
			}
			r := to.Ready()
			out = append(out, r.Messages...)
			to.Advance()
		}
	}
	return out
}

// A follower that voted for a leader must not vote again in the same term after that
// leader's heartbeat.
func TestVoteSurvivesSameTermHeartbeat(t *testing.T) {
	n1, n2, n3 := newTestNode(t, 1).(*node), newTestNode(t, 2).(*node), newTestNode(t, 3).(*node)
	n1.startElection()
	n3.startElection()
	r1, r3 := n1.Ready(), n3.Ready()
	n1.Advance()
	n3.Advance()

	resp := sendTo(t, n2, r1.Messages, 2, MsgVote)
	sendTo(t, n1, resp, 1, MsgVoteResp)
	if n1.role != Leader {
		t.Fatal("n1 should lead")
	}
	n1.Tick() // heartbeat
	hb := n1.Ready()
	n1.Advance()
	if len(sendTo(t, n2, hb.Messages, 2, MsgAppend)) != 1 {
		t.Fatal("heartbeat not delivered")
	}

	resp = sendTo(t, n2, r3.Messages, 2, MsgVote)
	if len(resp) != 1 || !resp[0].Reject {
		t.Fatalf("n2 should reject the second candidate: %#v", resp)
	}
	sendTo(t, n3, resp, 3, MsgVoteResp)
	if n3.role == Leader {
		t.Fatal("two leaders in term 1")
	}
}

func followerWithStaleTail(t *testing.T) *node {
	n := newTestNode(t, 2).(*node)
	n.term = 2
	n.log.entries = []Entry{{}, {Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 2}}
	return n
}

func TestFollowerAcksOnlyVerifiedPrefix(t *testing.T) {
	n := followerWithStaleTail(t)
	if err := n.Step(Message{Type: MsgAppend, From: 1, To: 2, Term: 3, Index: 2, LogTerm: 1}); err != nil {
		t.Fatal(err)
	}
	r := n.Ready()
	if len(r.Messages) != 1 || r.Messages[0].Reject || r.Messages[0].Index != 2 {
		t.Fatalf("reply = %#v, want ack at index 2", r.Messages)
	}
}

func TestFollowerDoesNotCommitUnverifiedTail(t *testing.T) {
	n := followerWithStaleTail(t)
	n.log.committed = 2
	n.log.applied = 2
	if err := n.Step(Message{Type: MsgAppend, From: 1, To: 2, Term: 3, Index: 2, LogTerm: 1, Commit: 3}); err != nil {
		t.Fatal(err)
	}
	r := n.Ready()
	if n.log.committed != 2 || len(r.CommittedEntries) != 0 {
		t.Fatalf("committed=%d entries=%#v", n.log.committed, r.CommittedEntries)
	}
}

func TestRecoverIgnoresTruncatedEntries(t *testing.T) {
	dir := t.TempDir()
	db, err := storage.Open(storage.Options{Dir: dir, SyncEvery: 1})
	if err != nil {
		t.Fatal(err)
	}
	p := NewPersister(db)
	if err := p.Persist(Ready{Entries: []Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}, {Index: 3, Term: 1}}, LastIndex: 3}); err != nil {
		t.Fatal(err)
	}
	if err := p.Persist(Ready{Entries: []Entry{{Index: 2, Term: 2}}, LastIndex: 2}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = storage.Open(storage.Options{Dir: dir, SyncEvery: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	got, err := RecoverNode(Config{ID: 1, Peers: []NodeID{1, 2, 3}, ElectionTick: 3, HeartbeatTick: 1}, NewPersister(db))
	if err != nil {
		t.Fatal(err)
	}
	l := got.(*node).log
	if term, _ := l.term(2); l.lastIndex() != 2 || term != 2 {
		t.Fatalf("lastIndex=%d term(2)=%d", l.lastIndex(), term)
	}
}

// Ready.LastIndex must reflect a truncation done by handleAppend.
func TestReadyReportsLastIndexAfterTruncation(t *testing.T) {
	n := followerWithStaleTail(t)
	e := Entry{Index: 3, Term: 3}
	if err := n.Step(Message{Type: MsgAppend, From: 1, To: 2, Term: 3, Index: 2, LogTerm: 1, Entries: []Entry{e}}); err != nil {
		t.Fatal(err)
	}
	if r := n.Ready(); r.LastIndex != 3 || len(r.Entries) != 1 {
		t.Fatalf("ready = %#v", r)
	}
}

func TestSingleNodeElectsAndCommits(t *testing.T) {
	n, err := NewNode(Config{ID: 1, Peers: []NodeID{1}, ElectionTick: 3, HeartbeatTick: 1})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10 && func() bool { r, _ := n.Status(); return r != Leader }(); i++ {
		n.Tick()
	}
	if role, _ := n.Status(); role != Leader {
		t.Fatal("single node never became leader")
	}
	n.Ready()
	n.Advance()
	if err := n.Propose([]byte("x")); err != nil {
		t.Fatal(err)
	}
	r := n.Ready()
	if len(r.CommittedEntries) != 1 || string(r.CommittedEntries[0].Data) != "x" {
		t.Fatalf("committed = %#v", r.CommittedEntries)
	}
}
