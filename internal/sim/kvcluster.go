// Package sim builds whole clusters inside one process on top of the simulated
// network. The test-suites and the demo program share it: it can crash and
// restart nodes, isolate them, and partition the network, which is how the
// system's fault tolerance is exercised without any real machines.
package sim

import (
	"time"

	"github.com/your-username/raftkv/internal/kv"
	"github.com/your-username/raftkv/internal/raft"
	"github.com/your-username/raftkv/internal/rsm"
	"github.com/your-username/raftkv/internal/storage"
	"github.com/your-username/raftkv/internal/transport"
)

// Options tune a simulated cluster.
type Options struct {
	// Seed makes network fault injection reproducible (0 picks a time-based seed).
	Seed int64
	// Unreliable enables random message delay and loss.
	Unreliable bool
	// MaxRaftState is the snapshot threshold in bytes (0 disables snapshots).
	MaxRaftState int
	// Raft overrides Raft timing.
	Raft raft.Config
	// SubmitTimeout overrides how long servers wait for a command to commit.
	SubmitTimeout time.Duration
	// PollInterval overrides the shard servers' migration poll period.
	PollInterval time.Duration
}

func (o Options) rsmConfig() rsm.Config {
	return rsm.Config{Raft: o.Raft, MaxRaftState: o.MaxRaftState, SubmitTimeout: o.SubmitTimeout}
}

func (o Options) newNetwork() *transport.Network {
	seed := o.Seed
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	net := transport.NewNetwork(seed)
	net.SetReliable(!o.Unreliable)
	return net
}

// KVCluster is a single replicated KV group on a simulated network.
type KVCluster struct {
	*Group
	Net *transport.Network
}

// NewKVCluster starts n replicas.
func NewKVCluster(n int, opts Options) *KVCluster {
	net := opts.newNetwork()
	g := NewGroup(net, replicaNames("kv", n), func(id int, peers []transport.Client, store storage.Storage, mux *transport.Mux) LiveNode {
		srv := kv.NewServer(kv.ServerConfig{ID: id, Peers: peers, Storage: store, RSM: opts.rsmConfig()})
		srv.RegisterRPC(mux)
		return LiveNode{Raft: srv.Raft(), Kill: srv.Kill}
	})
	return &KVCluster{Group: g, Net: net}
}

// Clerk returns a client that can reach every replica.
func (c *KVCluster) Clerk() *kv.Clerk { return kv.NewClerk(c.Clients()) }

// ClerkFor returns a client that only knows the given replicas.
func (c *KVCluster) ClerkFor(ids ...int) *kv.Clerk { return kv.NewClerk(c.Clients(ids...)) }
