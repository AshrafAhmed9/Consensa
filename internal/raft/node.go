package raft

import (
	"errors"
	"sort"
)

// Ready is the work the caller must do after the node has changed state. Do it in this
// order: save HardState and Entries to disk, then send Messages, then apply
// CommittedEntries. Saving before sending is what keeps votes and log entries from
// being lost in a crash.
type Ready struct {
	HardState        HardState
	Entries          []Entry
	CommittedEntries []Entry
	Messages         []Message
	// LastIndex is the node's last log index. Persist stores it when Entries is non-empty
	// so entries cut off the end of the log are not reloaded after a restart.
	LastIndex uint64
}

// Node is one Raft replica. It does no I/O and starts no goroutines: time moves only when
// Tick is called, and messages come in through Step and go out through Ready. That makes
// it easy to test.
type Node interface {
	// Step handles one message from another node.
	Step(Message) error
	// Tick advances the election and heartbeat clocks by one.
	Tick()
	// Propose appends data to the log. Only the leader accepts it.
	Propose([]byte) error
	// Ready returns the pending work, and Advance marks it as done.
	Ready() Ready
	Advance()
	// Status returns this node's role and term.
	Status() (Role, uint64)
	// Leader returns who this node believes the leader is, or 0 if it doesn't know. This
	// is a local guess and can be out of date.
	Leader() NodeID
}

type node struct {
	id NodeID
	// peers is the fixed voter set, including this node.
	peers []NodeID

	role                                                           Role
	term, vote, leader                                             uint64
	log                                                            *raftLog
	electionElapsed, heartbeatElapsed, electionTick, heartbeatTick int
	votes                                                          map[NodeID]bool
	preVote                                                        bool
	next, match                                                    map[NodeID]uint64
	msgs                                                           []Message
	unstable                                                       []Entry
	lastHard                                                       HardState
}

// NewNode creates a follower with an empty log.
func NewNode(c Config) (Node, error) {
	if c.ID == 0 || len(c.Peers) == 0 {
		return nil, errors.New("raft: ID and peers required")
	}
	if c.ElectionTick <= c.HeartbeatTick || c.HeartbeatTick <= 0 {
		return nil, errors.New("raft: election tick must exceed heartbeat tick")
	}
	found := false
	for _, p := range c.Peers {
		found = found || p == c.ID
	}
	if !found {
		return nil, errors.New("raft: local ID absent from peers")
	}
	n := &node{
		id: c.ID, peers: append([]NodeID(nil), c.Peers...),
		log: newLog(), electionTick: c.ElectionTick, heartbeatTick: c.HeartbeatTick,
		next: map[NodeID]uint64{}, match: map[NodeID]uint64{},
	}
	return n, nil
}

// Tick advances the clocks. A leader sends heartbeats; a voter that has heard nothing
// from a leader for too long starts a pre-vote.
func (n *node) Tick() {
	n.electionElapsed++
	if n.role == Leader {
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.heartbeatTick {
			n.heartbeatElapsed = 0
			n.broadcastAppend()
		}
	}
	if n.electionElapsed >= n.electionTick && n.role != Leader {
		n.electionElapsed = 0
		n.startPreVote()
	}
}

// Propose appends data to the log and sends it to the followers. Only the leader can.
func (n *node) Propose(data []byte) error {
	if n.role != Leader {
		return errors.New("raft: proposal to non-leader")
	}
	return n.proposeInternal(data)
}

// proposeInternal appends one entry to the log and starts replicating it.
func (n *node) proposeInternal(data []byte) error {
	e := Entry{Index: n.log.lastIndex() + 1, Term: n.term, Data: data}
	if err := n.log.append([]Entry{e}); err != nil {
		return err
	}
	n.unstable = append(n.unstable, e)
	n.match[n.id] = n.log.lastIndex()
	n.broadcastAppend()
	// With no other voters there are no replies to trigger a commit.
	n.advanceCommit()
	return nil
}

// Step handles one incoming message.
func (n *node) Step(m Message) error {
	if m.To != 0 && m.To != n.id {
		return errors.New("raft: wrong destination")
	}
	// A higher term makes us a follower. Pre-vote messages are the exception: they carry a
	// term that has not happened yet, and adopting it would defeat the point of pre-vote.
	if m.Type != MsgPreVote && m.Type != MsgPreVoteResp && m.Term > n.term {
		n.becomeFollower(m.Term, 0)
	}
	switch m.Type {
	case MsgPreVote:
		n.handlePreVote(m)
	case MsgPreVoteResp:
		n.handlePreVoteResp(m)
	case MsgVote:
		n.handleVote(m)
	case MsgVoteResp:
		n.handleVoteResp(m)
	case MsgAppend:
		n.handleAppend(m)
	case MsgAppendResp:
		n.handleAppendResp(m)
	default:
		return errors.New("raft: unknown message")
	}
	return nil
}

// Ready collects everything the caller still has to save, send and apply.
func (n *node) Ready() Ready {
	r := Ready{HardState: HardState{Term: n.term, Vote: n.vote, Commit: n.log.committed}, Entries: cloneEntries(n.unstable), Messages: append([]Message(nil), n.msgs...), LastIndex: n.log.lastIndex()}
	if n.log.applied < n.log.committed {
		r.CommittedEntries = n.log.entriesFrom(n.log.applied + 1)
		if len(r.CommittedEntries) > int(n.log.committed-n.log.applied) {
			r.CommittedEntries = r.CommittedEntries[:n.log.committed-n.log.applied]
		}
	}
	return r
}

// Advance marks the last Ready as handled.
func (n *node) Advance() {
	n.unstable = nil
	n.msgs = nil
	n.log.applied = n.log.committed
	n.lastHard = HardState{Term: n.term, Vote: n.vote, Commit: n.log.committed}
}

func (n *node) Status() (Role, uint64) { return n.role, n.term }
func (n *node) Leader() NodeID         { return NodeID(n.leader) }
func (n *node) send(m Message)         { m.From = n.id; n.msgs = append(n.msgs, m) }

// becomeFollower steps down (or stays a follower) in the given term.
func (n *node) becomeFollower(term uint64, leader NodeID) {
	n.role = Follower
	// A vote belongs to a term. Only forget it when the term moves forward, or a leader's
	// heartbeat in the same term would let us vote again and elect a second leader.
	if term > n.term {
		n.vote = 0
	}
	n.term = term
	n.leader = uint64(leader)
	n.votes = nil
	n.preVote = false
	n.electionElapsed = 0
}

// becomeLeader starts leading: it begins replicating from the end of its own log.
func (n *node) becomeLeader() {
	n.role = Leader
	n.leader = uint64(n.id)
	n.next = map[NodeID]uint64{}
	n.match = map[NodeID]uint64{n.id: n.log.lastIndex()}
	n.preVote = false
	for _, p := range n.peers {
		n.next[p] = n.log.lastIndex() + 1
	}
	n.broadcastAppend()
}

// broadcastAppend sends every other node whatever log entries it is missing.
func (n *node) broadcastAppend() {
	for _, p := range n.peers {
		if p != n.id {
			n.sendAppend(p)
		}
	}
}

// sendAppend sends one node the entries after the last one we think it has.
func (n *node) sendAppend(to NodeID) {
	next := n.next[to]
	prev := next - 1
	pt, _ := n.log.term(prev)
	n.send(Message{Type: MsgAppend, To: to, Term: n.term, Index: prev, LogTerm: pt, Commit: n.log.committed, Entries: n.log.entriesFrom(next)})
}

// handleAppend handles log entries (or a heartbeat) from the leader.
func (n *node) handleAppend(m Message) {
	if m.Term < n.term {
		n.send(Message{Type: MsgAppendResp, To: m.From, Term: n.term, Reject: true, Index: n.log.lastIndex()})
		return
	}
	n.becomeFollower(m.Term, m.From)
	if term, ok := n.log.term(m.Index); !ok || term != m.LogTerm {
		n.send(Message{Type: MsgAppendResp, To: m.From, Term: n.term, Reject: true, Index: n.log.lastIndex()})
		return
	}
	if err := n.log.append(m.Entries); err != nil {
		return
	}
	if len(m.Entries) > 0 {
		n.unstable = append(n.unstable, cloneEntries(m.Entries)...)
	}
	// Only the prefix this message verified matches the leader; a stale tail beyond it
	// must be neither acked nor committed.
	lastNew := m.Index + uint64(len(m.Entries))
	if m.Commit > n.log.committed {
		if c := min(m.Commit, lastNew); c > n.log.committed {
			n.log.committed = c
		}
	}
	n.send(Message{Type: MsgAppendResp, To: m.From, Term: n.term, Index: lastNew})
}

// handleAppendResp updates what we know a follower has, and commits what a quorum has.
func (n *node) handleAppendResp(m Message) {
	if n.role != Leader || m.Term != n.term {
		return
	}
	if m.Reject {
		if n.next[m.From] > 1 {
			n.next[m.From]--
		}
		n.sendAppend(m.From)
		return
	}
	n.match[m.From] = m.Index
	n.next[m.From] = m.Index + 1
	n.advanceCommit()
	if n.next[m.From] <= n.log.lastIndex() {
		n.sendAppend(m.From)
	}
}

// advanceCommit commits the highest entry that a quorum of voters has, if it is from the
// current term (an older-term entry is only committed along with a newer one).
//
// Each candidate index is tried from the highest down.
func (n *node) advanceCommit() {
	candidates := map[uint64]bool{n.log.lastIndex(): true}
	for _, m := range n.match {
		candidates[m] = true
	}
	sorted := make([]uint64, 0, len(candidates))
	for c := range candidates {
		sorted = append(sorted, c)
	}
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] > sorted[j] })
	for _, candidate := range sorted {
		if candidate <= n.log.committed {
			break
		}
		term, _ := n.log.term(candidate)
		if term != n.term {
			continue
		}
		acked := map[NodeID]bool{}
		for p, matchIndex := range n.match {
			if matchIndex >= candidate {
				acked[p] = true
			}
		}
		if n.hasQuorum(acked) {
			n.log.committed = candidate
			n.broadcastAppend()
			return
		}
	}
}

// hasQuorum reports whether the nodes in votes are a majority of the voters.
func (n *node) hasQuorum(votes map[NodeID]bool) bool {
	count := 0
	for _, p := range n.peers {
		if votes[p] {
			count++
		}
	}
	return count >= len(n.peers)/2+1
}

// otherPeers lists every voter except this node.
func (n *node) otherPeers() []NodeID {
	out := make([]NodeID, 0, len(n.peers))
	for _, p := range n.peers {
		if p != n.id {
			out = append(out, p)
		}
	}
	return out
}

// cloneEntries copies entries so later changes to the log do not affect them.
func cloneEntries(in []Entry) []Entry {
	out := make([]Entry, len(in))
	for i, e := range in {
		out[i] = Entry{Index: e.Index, Term: e.Term, Data: append([]byte(nil), e.Data...)}
	}
	return out
}
func min(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}
