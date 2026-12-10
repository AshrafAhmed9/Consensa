package ann

import (
	"github.com/ashraf/consensa/internal/vector"
	"testing"
)

// TestHNSWFindsNearest verifies the graph returns the nearest member on a deterministic toy set.
func TestHNSWFindsNearest(t *testing.T) {
	h, e := NewHNSW(Config{Dimension: 2, M: 4, EFConstruction: 8, EFSearch: 8, Seed: 1})
	if e != nil {
		t.Fatal(e)
	}
	for id, v := range map[string]vector.Vector{"a": {0, 0}, "b": {5, 5}, "c": {1, 1}} {
		if e := h.Insert(id, v); e != nil {
			t.Fatal(e)
		}
	}
	got, e := h.Search(vector.Vector{.9, .9}, 1, 0)
	if e != nil || len(got) != 1 || got[0].ID != "c" {
		t.Fatalf("search=%v,%v", got, e)
	}
}

// TestDeleteRemovesNodeAndLinks proves a deleted vector is gone and no other node still links to it.
func TestDeleteRemovesNodeAndLinks(t *testing.T) {
	h, _ := NewHNSW(Config{Dimension: 2, M: 4, EFConstruction: 8, EFSearch: 8, Seed: 1})
	_ = h.Insert("a", vector.Vector{0, 0})
	_ = h.Insert("z", vector.Vector{2, 2})
	if err := h.Delete("z"); err != nil {
		t.Fatal(err)
	}
	if len(h.nodes) != 1 {
		t.Fatalf("nodes after delete = %d", len(h.nodes))
	}
	for _, ids := range h.nodes["a"].neighbors {
		for _, id := range ids {
			if id == "z" {
				t.Fatal("link to deleted node survived")
			}
		}
	}
	if err := h.Delete("z"); err == nil {
		t.Fatal("deleting a missing ID should fail")
	}
}

// TestInsertNeverCreatesSelfLoop guards the publish-before-trim ordering used by insert.
func TestInsertNeverCreatesSelfLoop(t *testing.T) {
	h, _ := NewHNSW(Config{Dimension: 2, M: 4, EFConstruction: 8, EFSearch: 8, Seed: 1})
	_ = h.Insert("a", vector.Vector{0, 0})
	_ = h.Insert("b", vector.Vector{1, 1})
	for id, n := range h.nodes {
		for _, ids := range n.neighbors {
			for _, neighbor := range ids {
				if id == neighbor {
					t.Fatalf("self loop on %q", id)
				}
			}
		}
	}
}

func TestApplyMutationDeleteMissingIDIsNoop(t *testing.T) {
	h, _ := NewHNSW(Config{Dimension: 2, M: 4, EFConstruction: 8, EFSearch: 8, Seed: 1})
	del, _ := EncodeDeleteMutation("ghost")
	if err := h.ApplyMutation(del); err != nil {
		t.Fatalf("delete of unknown ID = %v, want nil", err)
	}
	ins, _ := EncodeMutation("a", []float32{1, 0})
	if err := h.ApplyMutation(ins); err != nil {
		t.Fatal(err)
	}
}
