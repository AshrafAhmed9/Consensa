// Package raft implements one deterministic Raft replica following Ongaro and Ousterhout.
// A Node consumes messages and explicit ticks, returning persistence, application, and
// networking work in Ready; it never starts a goroutine or performs I/O itself. The set of
// voters is fixed when the node is created.
package raft
