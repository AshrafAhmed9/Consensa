// Package storage is a small on-disk key-value store used as Raft's durable log.
//
// Each write is appended to a checksummed write-ahead log (WAL) and kept in an in-memory
// map that serves reads. Open replays the WAL to rebuild the map. No compaction, so the WAL
// only grows.
package storage
