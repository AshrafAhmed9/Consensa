package raft

import (
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/ashraf/consensa/internal/storage"
)

// These tests run Hosts over real TCP sockets with real on-disk storage. cluster_test.go
// covers the protocol itself; these cover the wiring around it (message framing, saving to
// disk, a node failing).

// applyLog records committed entries per node. Own mutex, since Apply runs on whichever
// goroutine is driving that host.
type applyLog struct {
	mu      sync.Mutex
	entries map[NodeID][][]byte
}

func newApplyLog() *applyLog { return &applyLog{entries: map[NodeID][][]byte{}} }

func (a *applyLog) applierFor(id NodeID) func(Entry) error {
	return func(e Entry) error {
		a.mu.Lock()
		defer a.mu.Unlock()
		a.entries[id] = append(a.entries[id], append([]byte(nil), e.Data...))
		return nil
	}
}

func (a *applyLog) count(id NodeID) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.entries[id])
}

func (a *applyLog) last(id NodeID) []byte {
	a.mu.Lock()
	defer a.mu.Unlock()
	entries := a.entries[id]
	if len(entries) == 0 {
		return nil
	}
	return entries[len(entries)-1]
}

// freeTCPAddr grabs a loopback port and releases it. Small reuse race before the caller
// listens; fine for tests.
func freeTCPAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("release port: %v", err)
	}
	return addr
}

// testHost bundles one node's storage, persister and transport so a test can crash and
// recover it on its own.
type testHost struct {
	id   NodeID
	dir  string
	db   *storage.DB
	host *Host
}

func startTestHost(t *testing.T, id NodeID, groupPeers []NodeID, addr string, transportPeers map[NodeID]string, apply func(Entry) error) *testHost {
	t.Helper()
	dir := t.TempDir()
	db, err := storage.Open(storage.Options{Dir: dir, SyncEvery: 1})
	if err != nil {
		t.Fatalf("node %d: open storage: %v", id, err)
	}
	host, err := NewHost(HostConfig{
		Raft:          Config{ID: id, Peers: groupPeers, ElectionTick: 50, HeartbeatTick: 5},
		ListenAddress: addr,
		Peers:         transportPeers,
		Persister:     NewPersister(db),
		Apply:         apply,
	})
	if err != nil {
		t.Fatalf("node %d: start host: %v", id, err)
	}
	return &testHost{id: id, dir: dir, db: db, host: host}
}

func (h *testHost) close(t *testing.T) {
	t.Helper()
	if err := h.host.Close(); err != nil {
		t.Errorf("node %d: close transport: %v", h.id, err)
	}
	if err := h.db.Close(); err != nil {
		t.Errorf("node %d: close storage: %v", h.id, err)
	}
}

// TestHostStaggersEqualElectionTimeouts checks production Hosts don't time out together
// and split every election forever. The offset is deterministic, so a restarted replica
// keeps its timeout.
func TestHostStaggersEqualElectionTimeouts(t *testing.T) {
	ids := []NodeID{1, 2, 3}
	addrs := map[NodeID]string{1: freeTCPAddr(t), 2: freeTCPAddr(t), 3: freeTCPAddr(t)}
	log := newApplyLog()
	seen := map[int]bool{}
	for _, id := range ids {
		peers := map[NodeID]string{}
		for _, other := range ids {
			if other != id {
				peers[other] = addrs[other]
			}
		}
		h := startTestHost(t, id, ids, addrs[id], peers, log.applierFor(id))
		defer h.close(t)
		timeout := h.host.node.(*node).electionTick
		if seen[timeout] {
			t.Fatalf("node %d reused election timeout %d", id, timeout)
		}
		seen[timeout] = true
	}
}

// driveHosts ticks each host on its own goroutine until stop is closed. Concurrent ticking
// is what exercises the Host mutex and inbound TCP handlers.
func driveHosts(hosts []*testHost, tickInterval time.Duration, stop <-chan struct{}) *sync.WaitGroup {
	var wg sync.WaitGroup
	for _, h := range hosts {
		wg.Add(1)
		go func(h *testHost) {
			defer wg.Done()
			ticker := time.NewTicker(tickInterval)
			defer ticker.Stop()
			for {
				select {
				case <-stop:
					return
				case <-ticker.C:
					// Tick errors are expected at startup (not leader yet, peer not listening) and after a
					// deliberate node kill.
					_ = h.host.Tick()
				}
			}
		}(h)
	}
	return &wg
}

// proposeToLeader retries Propose on each live host until one accepts or deadline passes.
// Host doesn't expose Role on purpose; the "not leader" error is what clients get.
func proposeToLeader(hosts []*testHost, data []byte, deadline time.Duration) error {
	end := time.Now().Add(deadline)
	lastErr := errors.New("no host accepted the proposal")
	for time.Now().Before(end) {
		for _, h := range hosts {
			if err := h.host.Propose(data); err == nil {
				return nil
			} else {
				lastErr = err
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	return lastErr
}

func waitForCount(t *testing.T, log *applyLog, id NodeID, want int, deadline time.Duration) {
	t.Helper()
	end := time.Now().Add(deadline)
	for time.Now().Before(end) {
		if log.count(id) >= want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("node %d: applied %d entries, want at least %d within %s", id, log.count(id), want, deadline)
}

// waitForLast waits for a specific command, not a count. A crash test can commit its
// leader-discovery probe before the crash, so a count says nothing about the later command.
func waitForLast(t *testing.T, log *applyLog, id NodeID, want string, deadline time.Duration) {
	t.Helper()
	end := time.Now().Add(deadline)
	for time.Now().Before(end) {
		if string(log.last(id)) == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("node %d: most recent applied entry is %q, want %q within %s", id, log.last(id), want, deadline)
}

// TestHostTCPClusterElectsAndReplicates runs three Hosts on loopback sockets, each with its
// own on-disk storage via Persister. They must elect a leader and replicate a proposal's
// exact bytes to every Apply.
func TestHostTCPClusterElectsAndReplicates(t *testing.T) {
	ids := []NodeID{1, 2, 3}
	addrs := map[NodeID]string{1: freeTCPAddr(t), 2: freeTCPAddr(t), 3: freeTCPAddr(t)}
	log := newApplyLog()

	var hosts []*testHost
	for _, id := range ids {
		peers := map[NodeID]string{}
		for _, other := range ids {
			if other != id {
				peers[other] = addrs[other]
			}
		}
		h := startTestHost(t, id, ids, addrs[id], peers, log.applierFor(id))
		hosts = append(hosts, h)
		defer h.close(t)
	}

	stop := make(chan struct{})
	wg := driveHosts(hosts, 10*time.Millisecond, stop)
	defer func() { close(stop); wg.Wait() }()

	if err := proposeToLeader(hosts, []byte("hello over real tcp"), 20*time.Second); err != nil {
		t.Fatalf("no leader accepted a proposal within the deadline: %v", err)
	}

	for _, id := range ids {
		waitForCount(t, log, id, 1, 15*time.Second)
		if got := log.last(id); string(got) != "hello over real tcp" {
			t.Fatalf("node %d: applied %q, want %q", id, got, "hello over real tcp")
		}
	}
}

// TestHostTCPClusterSurvivesLeaderFailure closes the current leader's socket like a crashed
// process. The surviving majority must elect a new leader over TCP and keep committing.
func TestHostTCPClusterSurvivesLeaderFailure(t *testing.T) {
	ids := []NodeID{1, 2, 3}
	addrs := map[NodeID]string{1: freeTCPAddr(t), 2: freeTCPAddr(t), 3: freeTCPAddr(t)}
	log := newApplyLog()

	var hosts []*testHost
	for _, id := range ids {
		peers := map[NodeID]string{}
		for _, other := range ids {
			if other != id {
				peers[other] = addrs[other]
			}
		}
		hosts = append(hosts, startTestHost(t, id, ids, addrs[id], peers, log.applierFor(id)))
	}

	stop := make(chan struct{})
	wg := driveHosts(hosts, 10*time.Millisecond, stop)

	if err := proposeToLeader(hosts, []byte("before failure"), 20*time.Second); err != nil {
		t.Fatalf("initial proposal failed: %v", err)
	}
	for _, id := range ids {
		waitForCount(t, log, id, 1, 15*time.Second)
	}

	// Find the leader by proposing a marker on each host. The extra committed entry is fine,
	// the asserts only check that counts grow.
	var leader *testHost
	var others []*testHost
	for _, h := range hosts {
		if err := h.host.Propose([]byte("probe")); err == nil {
			leader = h
		} else {
			others = append(others, h)
		}
	}
	if leader == nil {
		t.Fatal("no leader found to fail")
	}

	// Close the leader's transport so peers see dial failures, like a real crash.
	if err := leader.host.Close(); err != nil {
		t.Fatalf("closing leader transport: %v", err)
	}
	if err := leader.db.Close(); err != nil {
		t.Fatalf("closing leader storage: %v", err)
	}

	if err := proposeToLeader(others, []byte("after failure"), 25*time.Second); err != nil {
		t.Fatalf("no new leader emerged among survivors within the deadline: %v", err)
	}
	// "before failure" was on all three nodes before the kill. "probe" was sent but the leader
	// closed before confirming it, so whether it lands is undefined and asserting on it
	// would be flaky. The deterministic part is that the surviving majority keeps going, so at
	// least the pre-failure entry plus the post-failure one.
	for _, h := range others {
		waitForLast(t, log, h.id, "after failure", 15*time.Second)
	}

	close(stop)
	wg.Wait()
	for _, h := range others {
		h.close(t)
	}
}
