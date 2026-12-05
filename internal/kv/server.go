package kv

import (
	"encoding/json"
	"errors"

	"github.com/your-username/raftkv/internal/raft"
	"github.com/your-username/raftkv/internal/rsm"
	"github.com/your-username/raftkv/internal/storage"
	"github.com/your-username/raftkv/internal/transport"
)

// ServerConfig configures one replica of a KV group.
type ServerConfig struct {
	// ID is this replica's index in Peers.
	ID int
	// Peers holds a client for every replica of the group, indexed by id.
	Peers []transport.Client
	// Storage is where Raft state and snapshots are persisted.
	Storage storage.Storage
	// RSM configures Raft, snapshot threshold and submit timeout.
	RSM rsm.Config
}

// Server is one replica of the replicated key-value store.
type Server struct {
	rsm   *rsm.RSM
	store *Store
}

// NewServer starts a replica. Register its RPC handlers with RegisterRPC.
func NewServer(cfg ServerConfig) *Server {
	store := NewStore()
	return &Server{
		store: store,
		rsm:   rsm.New(cfg.RSM, cfg.ID, cfg.Peers, cfg.Storage, store),
	}
}

// RegisterRPC installs both the client-facing and the Raft RPC handlers.
func (s *Server) RegisterRPC(mux *transport.Mux) {
	transport.Register(mux, MethodCommand, s.Command)
	s.rsm.Raft().RegisterRPC(mux)
}

// Raft exposes the underlying Raft node (status, tests).
func (s *Server) Raft() *raft.Raft { return s.rsm.Raft() }

// Kill stops the replica.
func (s *Server) Kill() { s.rsm.Kill() }

// Command executes a client request: it is committed through Raft and then
// applied to the store. Only the leader can answer; followers reply
// ErrWrongLeader with a hint.
func (s *Server) Command(args *CommandArgs, reply *CommandReply) {
	reply.Leader = -1
	if !args.Valid() {
		reply.Err = ErrBadRequest
		return
	}
	cmd, err := json.Marshal(args)
	if err != nil {
		reply.Err = ErrBadRequest
		return
	}
	res, err := s.rsm.Submit(cmd)
	switch {
	case err == nil:
		r := decodeResult(res)
		reply.Err, reply.Value = r.Err, r.Value
	case errors.Is(err, rsm.ErrTimeout):
		reply.Err = ErrTimeout
	default: // wrong leader, or shutting down
		reply.Err = ErrWrongLeader
		reply.Leader = s.rsm.LeaderHint()
	}
}
