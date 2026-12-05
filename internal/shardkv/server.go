package shardkv

import (
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/your-username/raftkv/internal/kv"
	"github.com/your-username/raftkv/internal/raft"
	"github.com/your-username/raftkv/internal/rsm"
	"github.com/your-username/raftkv/internal/shardctrler"
	"github.com/your-username/raftkv/internal/storage"
	"github.com/your-username/raftkv/internal/transport"
)

// ServerConfig configures one replica of a shard group.
type ServerConfig struct {
	// GID is the group this replica belongs to; ID is its index in Peers.
	GID int
	ID  int
	// Peers holds a client for every replica of this group, indexed by id.
	Peers []transport.Client
	// Storage persists Raft state and snapshots.
	Storage storage.Storage
	// RSM configures Raft, snapshot threshold and submit timeout.
	RSM rsm.Config
	// Controllers are the network names of the shard controller replicas, in
	// replica-id order.
	Controllers []string
	// Dialer connects to other nodes by name (controllers and other groups).
	Dialer transport.Dialer
	// PollInterval is the period of the migration loop (default 50ms); the
	// configuration poll runs at twice that period.
	PollInterval time.Duration
}

// Server is one replica of a shard group.
type Server struct {
	cfg    ServerConfig
	m      *machine
	rsm    *rsm.RSM
	ctrler *shardctrler.Clerk
	done   chan struct{}
	once   sync.Once
}

// NewServer starts a replica and its background configuration and migration
// loops. Only the group's current Raft leader acts on them.
func NewServer(cfg ServerConfig) *Server {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 50 * time.Millisecond
	}
	m := newMachine(cfg.GID)
	ctrlClients := make([]transport.Client, len(cfg.Controllers))
	for i, name := range cfg.Controllers {
		ctrlClients[i] = cfg.Dialer(name)
	}
	ck := shardctrler.NewClerk(ctrlClients)
	ck.Timeout = time.Second // never let a dead controller wedge the loop
	s := &Server{
		cfg:    cfg,
		m:      m,
		rsm:    rsm.New(cfg.RSM, cfg.ID, cfg.Peers, cfg.Storage, m),
		ctrler: ck,
		done:   make(chan struct{}),
	}
	go s.loop(2*cfg.PollInterval, s.pollConfig)
	go s.loop(cfg.PollInterval, s.migrate)
	return s
}

// RegisterRPC installs client, migration and Raft RPC handlers.
func (s *Server) RegisterRPC(mux *transport.Mux) {
	transport.Register(mux, MethodCommand, s.Command)
	transport.Register(mux, MethodPullShards, s.PullShards)
	transport.Register(mux, MethodDeleteShards, s.DeleteShards)
	s.rsm.Raft().RegisterRPC(mux)
}

// Raft exposes the underlying Raft node.
func (s *Server) Raft() *raft.Raft { return s.rsm.Raft() }

// Kill stops the replica and its background loops.
func (s *Server) Kill() {
	s.once.Do(func() { close(s.done) })
	s.rsm.Kill()
}

// Info is a snapshot of a replica's sharding state.
type Info struct {
	GID       int
	ConfigNum int
	Shards    [NShards]ShardState
	Keys      int
	Raft      raft.Status
}

// Info returns the replica's current sharding state.
func (s *Server) Info() Info {
	return Info{
		GID:       s.cfg.GID,
		ConfigNum: s.m.configNum(),
		Shards:    s.m.shardStates(),
		Keys:      s.m.keyCount(),
		Raft:      s.rsm.Raft().Status(),
	}
}

func (s *Server) isLeader() bool {
	_, leader := s.rsm.Raft().GetState()
	return leader
}

func (s *Server) loop(every time.Duration, fn func()) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-t.C:
			if s.isLeader() {
				fn()
			}
		}
	}
}

func (s *Server) submit(o op) (Err, []byte) {
	cmd, err := json.Marshal(o)
	if err != nil {
		return ErrBadRequest, nil
	}
	res, err := s.rsm.Submit(cmd)
	switch {
	case err == nil:
		return OK, res
	case errors.Is(err, rsm.ErrTimeout):
		return ErrTimeout, nil
	default:
		return ErrWrongLeader, nil
	}
}

// Command serves a client request for a key.
func (s *Server) Command(args *CommandArgs, reply *CommandReply) {
	reply.Leader = -1
	switch args.Op {
	case kv.OpGet, kv.OpPut, kv.OpAppend, kv.OpDelete:
	default:
		reply.Err = ErrBadRequest
		return
	}
	if args.Key == "" {
		reply.Err = ErrBadRequest
		return
	}
	// Only the leader answers: a lagging follower could wrongly claim the shard
	// belongs elsewhere, sending the client on a pointless detour.
	if !s.isLeader() {
		reply.Err = ErrWrongLeader
		reply.Leader = s.rsm.LeaderHint()
		return
	}
	if !s.m.canServe(Key2Shard(args.Key)) {
		reply.Err = ErrWrongGroup
		return
	}
	code, res := s.submit(op{Kind: opClient, Client: *args})
	if code != OK {
		reply.Err = code
		if code == ErrWrongLeader {
			reply.Leader = s.rsm.LeaderHint()
		}
		return
	}
	r := decodeResult(res)
	reply.Err, reply.Value = r.Err, r.Value
}

// PullShards hands shards that this group no longer owns to their new owner.
// It is a pure read of state that is frozen once a shard is BePulled, so any
// replica that has reached the requester's configuration can answer.
func (s *Server) PullShards(args *PullArgs, reply *PullReply) {
	shards, code := s.m.extractShards(args.ConfigNum, args.ShardIDs)
	reply.Err, reply.Shards = code, shards
}

// DeleteShards removes shards the new owner has confirmed receiving.
func (s *Server) DeleteShards(args *DeleteArgs, reply *DeleteReply) {
	cur := s.m.configNum()
	switch {
	case args.ConfigNum > cur:
		reply.Err = ErrNotReady
		return
	case args.ConfigNum < cur:
		return // already deleted
	}
	reply.Err, _ = s.submit(op{Kind: opDelete, ConfigNum: args.ConfigNum, ShardIDs: args.ShardIDs})
}

// pollConfig asks the controller for the next configuration and, if there is
// one and the group is ready for it, commits it to the group's log.
func (s *Server) pollConfig() {
	if !s.m.stable() {
		return // finish the current migration before looking further ahead
	}
	next := s.m.configNum() + 1
	cfg, err := s.ctrler.Query(next)
	if err != nil || cfg.Num != next {
		return
	}
	s.submit(op{Kind: opConfig, Config: cfg})
}

// migrate drives shard hand-over: fetch Pulling shards from their previous
// owners, then ask previous owners to delete shards we have installed.
func (s *Server) migrate() {
	v := s.m.view()
	var wg sync.WaitGroup
	for gid, ids := range v.groupByPreviousOwner(Pulling) {
		wg.Add(1)
		go func(servers []string, ids []int) {
			defer wg.Done()
			s.pullFrom(servers, v.cfg.Num, ids)
		}(v.prev.Groups[gid], ids)
	}
	for gid, ids := range v.groupByPreviousOwner(GCing) {
		wg.Add(1)
		go func(servers []string, ids []int) {
			defer wg.Done()
			s.deleteAt(servers, v.cfg.Num, ids)
		}(v.prev.Groups[gid], ids)
	}
	wg.Wait()
}

func (s *Server) pullFrom(servers []string, configNum int, ids []int) {
	for _, name := range servers {
		var reply PullReply
		err := s.cfg.Dialer(name).Call(MethodPullShards, &PullArgs{ConfigNum: configNum, ShardIDs: ids}, &reply)
		if err != nil || reply.Err != OK {
			continue
		}
		if len(reply.Shards) > 0 {
			s.submit(op{Kind: opInsert, ConfigNum: configNum, Shards: reply.Shards})
		}
		return
	}
}

func (s *Server) deleteAt(servers []string, configNum int, ids []int) {
	for _, name := range servers {
		var reply DeleteReply
		err := s.cfg.Dialer(name).Call(MethodDeleteShards, &DeleteArgs{ConfigNum: configNum, ShardIDs: ids}, &reply)
		if err != nil || reply.Err != OK {
			continue
		}
		s.submit(op{Kind: opConfirm, ConfigNum: configNum, ShardIDs: ids})
		return
	}
}
