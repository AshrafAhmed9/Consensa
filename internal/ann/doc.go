// Package ann is the HNSW nearest-neighbour index. Mutations are explicit (Mutation in
// persist.go) so Raft can replicate them. Same mutation sequence and Config.Seed give
// every replica the same graph.
//
// DurableNode (durable.go) runs an HNSW behind a raft.Host over TCP with a storage.DB.
// A restarted node replays its own Raft log to rebuild the graph.
package ann
