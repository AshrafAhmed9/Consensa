package raft

import (
	"testing"

	"github.com/ashraf/consensa/internal/storage"
)

// TestPersisterDurablyRestoresHardState proves a Ready hard state survives a storage restart.
func TestPersisterDurablyRestoresHardState(t *testing.T) {
	dir := t.TempDir()
	db, err := storage.Open(storage.Options{Dir: dir, SyncEvery: 1})
	if err != nil {
		t.Fatal(err)
	}
	p := NewPersister(db)
	if err := p.Persist(Ready{HardState: HardState{Term: 4, Vote: 2, Commit: 7}}); err != nil {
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
	got, err := NewPersister(db).LoadHardState()
	if err != nil || got != (HardState{Term: 4, Vote: 2, Commit: 7}) {
		t.Fatalf("state = %#v, %v", got, err)
	}
}

// TestRecoverNodeReplaysCommittedEntries proves a crash after durable commit but before
// state-machine apply exposes the same committed command after restart.
func TestRecoverNodeReplaysCommittedEntries(t *testing.T) {
	dir := t.TempDir()
	db, err := storage.Open(storage.Options{Dir: dir, SyncEvery: 1})
	if err != nil {
		t.Fatal(err)
	}
	persist := NewPersister(db)
	entry := Entry{Index: 1, Term: 2, Data: []byte("set x")}
	if err := persist.Persist(Ready{HardState: HardState{Term: 2, Vote: 1, Commit: 1}, Entries: []Entry{entry}, LastIndex: 1}); err != nil {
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
	node, err := RecoverNode(Config{ID: 1, Peers: []NodeID{1}, ElectionTick: 3, HeartbeatTick: 1}, NewPersister(db))
	if err != nil {
		t.Fatal(err)
	}
	ready := node.Ready()
	if len(ready.CommittedEntries) != 1 || string(ready.CommittedEntries[0].Data) != "set x" {
		t.Fatalf("recovered committed entries = %#v", ready.CommittedEntries)
	}
}
