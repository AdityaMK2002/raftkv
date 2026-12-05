package sim

import (
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/your-username/raftkv/internal/shardctrler"
	"github.com/your-username/raftkv/internal/shardkv"
	"github.com/your-username/raftkv/internal/storage"
	"github.com/your-username/raftkv/internal/transport"
)

// ShardCluster is a complete sharded deployment on one simulated network: a
// replicated shard controller plus any number of replica groups.
type ShardCluster struct {
	Net  *transport.Network
	Ctrl *Group

	opts Options

	mu     sync.Mutex
	groups map[int]*Group
}

// NewShardCluster starts a controller group of nCtrl replicas and no data groups.
func NewShardCluster(nCtrl int, opts Options) *ShardCluster {
	net := opts.newNetwork()
	ctrl := NewGroup(net, replicaNames("ctrl", nCtrl), func(id int, peers []transport.Client, store storage.Storage, mux *transport.Mux) LiveNode {
		srv := shardctrler.NewServer(shardctrler.ServerConfig{ID: id, Peers: peers, Storage: store, RSM: opts.rsmConfig()})
		srv.RegisterRPC(mux)
		return LiveNode{Raft: srv.Raft(), Kill: srv.Kill}
	})
	return &ShardCluster{Net: net, Ctrl: ctrl, opts: opts, groups: make(map[int]*Group)}
}

// AddGroup starts n replicas for group gid. The group serves nothing until it
// is added to the configuration with Join.
func (c *ShardCluster) AddGroup(gid, n int) *Group {
	c.mu.Lock()
	defer c.mu.Unlock()
	if g, ok := c.groups[gid]; ok {
		return g
	}
	names := replicaNames(fmt.Sprintf("g%d", gid), n)
	ctrlNames := c.Ctrl.Names()
	g := NewGroup(c.Net, names, func(id int, peers []transport.Client, store storage.Storage, mux *transport.Mux) LiveNode {
		srv := shardkv.NewServer(shardkv.ServerConfig{
			GID: gid, ID: id, Peers: peers, Storage: store,
			RSM:          c.opts.rsmConfig(),
			Controllers:  ctrlNames,
			Dialer:       c.Net.Dialer(names[id]),
			PollInterval: c.opts.PollInterval,
		})
		srv.RegisterRPC(mux)
		return LiveNode{Raft: srv.Raft(), Kill: srv.Kill, Service: srv}
	})
	c.groups[gid] = g
	return g
}

func infoOf(n *LiveNode) shardkv.Info { return n.Service.(*shardkv.Server).Info() }

// Group returns the replica group gid (nil if unknown).
func (c *ShardCluster) Group(gid int) *Group {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.groups[gid]
}

// GIDs returns the known group ids in ascending order.
func (c *ShardCluster) GIDs() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]int, 0, len(c.groups))
	for gid := range c.groups {
		out = append(out, gid)
	}
	sort.Ints(out)
	return out
}

// CtrlClerk returns a client of the shard controller.
func (c *ShardCluster) CtrlClerk() *shardctrler.Clerk {
	return shardctrler.NewClerk(c.Ctrl.Clients())
}

// Join adds the (already started) groups to the cluster configuration.
func (c *ShardCluster) Join(ck *shardctrler.Clerk, gids ...int) error {
	servers := make(map[int][]string, len(gids))
	for _, gid := range gids {
		g := c.Group(gid)
		if g == nil {
			return fmt.Errorf("sim: group %d was never added", gid)
		}
		servers[gid] = g.Names()
	}
	return ck.Join(servers)
}

// Clerk returns a sharded-KV client.
func (c *ShardCluster) Clerk() *shardkv.Clerk {
	return shardkv.NewClerk(c.Ctrl.Clients(), c.Net.Dialer(""))
}

// Shutdown kills every node.
func (c *ShardCluster) Shutdown() {
	c.mu.Lock()
	groups := make([]*Group, 0, len(c.groups))
	for _, g := range c.groups {
		groups = append(groups, g)
	}
	c.mu.Unlock()
	for _, g := range groups {
		g.Shutdown()
	}
	c.Ctrl.Shutdown()
}

// WaitForConfig blocks until every running group's leader has applied
// configuration num and has no migration in flight, or the timeout expires.
func (c *ShardCluster) WaitForConfig(num int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if c.settled(num) {
			return true
		}
		time.Sleep(25 * time.Millisecond)
	}
	return false
}

func (c *ShardCluster) settled(num int) bool {
	ck := c.CtrlClerk()
	ck.Timeout = time.Second
	cfg, err := ck.Query(num)
	if err != nil || cfg.Num != num {
		return false
	}
	for gid := range cfg.Groups {
		g := c.Group(gid)
		if g == nil {
			return false
		}
		leader := g.Leader()
		if leader < 0 {
			return false
		}
		info, ok := c.Info(gid, leader)
		if !ok || info.ConfigNum != num {
			return false
		}
		for _, st := range info.Shards {
			if st != shardkv.Invalid && st != shardkv.Serving {
				return false
			}
		}
	}
	return true
}

// Info returns the sharding state of replica id of group gid.
func (c *ShardCluster) Info(gid, id int) (shardkv.Info, bool) {
	g := c.Group(gid)
	if g == nil {
		return shardkv.Info{}, false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.nodes[id] == nil {
		return shardkv.Info{}, false
	}
	return infoOf(g.nodes[id]), true
}
