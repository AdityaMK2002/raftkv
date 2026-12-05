package sim

import (
	"fmt"
	"sync"
	"time"

	"github.com/your-username/raftkv/internal/raft"
	"github.com/your-username/raftkv/internal/storage"
	"github.com/your-username/raftkv/internal/transport"
)

// LiveNode is a running replica as seen by the simulator.
type LiveNode struct {
	Raft *raft.Raft
	Kill func()
	// Service is the server object (for example *shardkv.Server), kept so the
	// simulator can inspect it.
	Service any
}

// NodeFactory builds a replica. It must register all of the replica's RPC
// handlers on mux.
type NodeFactory func(id int, peers []transport.Client, store storage.Storage, mux *transport.Mux) LiveNode

// Group is a set of replicas of one Raft group living on a simulated network.
// It knows how to crash, restart, isolate and inspect them, independent of what
// service the replicas run.
type Group struct {
	net     *transport.Network
	names   []string
	factory NodeFactory

	mu     sync.Mutex
	nodes  []*LiveNode
	stores []*storage.Memory
}

// NewGroup creates and starts one replica per name.
func NewGroup(net *transport.Network, names []string, factory NodeFactory) *Group {
	g := &Group{
		net:     net,
		names:   names,
		factory: factory,
		nodes:   make([]*LiveNode, len(names)),
		stores:  make([]*storage.Memory, len(names)),
	}
	for i := range names {
		g.stores[i] = storage.NewMemory()
		g.Start(i)
	}
	return g
}

func replicaNames(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s-%d", prefix, i)
	}
	return out
}

// Size returns the number of replicas.
func (g *Group) Size() int { return len(g.names) }

// Name returns the network name of replica i.
func (g *Group) Name(i int) string { return g.names[i] }

// Names returns all replica names, in replica-id order.
func (g *Group) Names() []string { return append([]string(nil), g.names...) }

// Start boots replica i from whatever is in its storage. It is a no-op if the
// replica is already running.
func (g *Group) Start(i int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.nodes[i] != nil {
		return
	}
	peers := make([]transport.Client, len(g.names))
	for j := range peers {
		peers[j] = g.net.Dial(g.names[i], g.names[j])
	}
	mux := transport.NewMux()
	node := g.factory(i, peers, g.stores[i], mux)
	g.nodes[i] = &node
	g.net.AddServer(g.names[i], mux)
	g.net.Connect(g.names[i])
}

// Crash kills replica i but keeps its durable storage.
func (g *Group) Crash(i int) {
	g.net.RemoveServer(g.names[i])
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.nodes[i] == nil {
		return
	}
	g.nodes[i].Kill()
	g.nodes[i] = nil
	g.stores[i] = g.stores[i].Clone() // orphan any goroutine still holding the old store
}

// Restart crashes and immediately restarts replica i.
func (g *Group) Restart(i int) {
	g.Crash(i)
	g.Start(i)
}

// Shutdown kills every replica.
func (g *Group) Shutdown() {
	for i := range g.names {
		g.Crash(i)
	}
}

// Running reports whether replica i is up.
func (g *Group) Running(i int) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.nodes[i] != nil
}

// Isolate cuts replica i off from every other node (it keeps running).
func (g *Group) Isolate(i int) { g.net.Disconnect(g.names[i]) }

// Rejoin reverses Isolate.
func (g *Group) Rejoin(i int) { g.net.Connect(g.names[i]) }

// Partition splits the replicas into two sides that cannot talk to each other.
func (g *Group) Partition(a, b []int) {
	g.net.Partition(g.pick(a), g.pick(b))
}

// Heal removes every partition and isolation on the whole network.
func (g *Group) Heal() { g.net.Heal() }

func (g *Group) pick(ids []int) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = g.names[id]
	}
	return out
}

// Clients returns external clients for the given replica ids (all if none given).
func (g *Group) Clients(ids ...int) []transport.Client {
	if len(ids) == 0 {
		ids = make([]int, len(g.names))
		for i := range ids {
			ids[i] = i
		}
	}
	out := make([]transport.Client, len(ids))
	for i, id := range ids {
		out[i] = g.net.Dial("", g.names[id])
	}
	return out
}

// Leader returns the id of the running replica with the highest term that
// believes it is leader, or -1.
func (g *Group) Leader() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	best, bestTerm := -1, -1
	for i, n := range g.nodes {
		if n == nil {
			continue
		}
		if term, ok := n.Raft.GetState(); ok && term > bestTerm {
			best, bestTerm = i, term
		}
	}
	return best
}

// WaitForLeader blocks until some replica is leader or the timeout expires.
func (g *Group) WaitForLeader(timeout time.Duration) (int, bool) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if l := g.Leader(); l >= 0 {
			return l, true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return -1, false
}

// Status returns replica i's Raft status (ok is false if it is down).
func (g *Group) Status(i int) (st raft.Status, ok bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.nodes[i] == nil {
		return raft.Status{}, false
	}
	return g.nodes[i].Raft.Status(), true
}

// StateSize returns replica i's persisted Raft state size in bytes.
func (g *Group) StateSize(i int) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.stores[i].RaftStateSize()
}

// SnapshotSize returns replica i's persisted snapshot size in bytes.
func (g *Group) SnapshotSize(i int) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.stores[i].SnapshotSize()
}
