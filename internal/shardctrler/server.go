package shardctrler

import (
	"encoding/json"
	"errors"

	"github.com/your-username/raftkv/internal/raft"
	"github.com/your-username/raftkv/internal/rsm"
	"github.com/your-username/raftkv/internal/storage"
	"github.com/your-username/raftkv/internal/transport"
)

// ServerConfig configures one replica of the controller group.
type ServerConfig struct {
	ID      int
	Peers   []transport.Client
	Storage storage.Storage
	RSM     rsm.Config
}

// Server is one replica of the shard controller.
type Server struct {
	rsm *rsm.RSM
}

// NewServer starts a controller replica.
func NewServer(cfg ServerConfig) *Server {
	return &Server{rsm: rsm.New(cfg.RSM, cfg.ID, cfg.Peers, cfg.Storage, NewState())}
}

// RegisterRPC installs the controller and Raft RPC handlers.
func (s *Server) RegisterRPC(mux *transport.Mux) {
	transport.Register(mux, MethodCommand, s.Command)
	s.rsm.Raft().RegisterRPC(mux)
}

// Raft exposes the underlying Raft node.
func (s *Server) Raft() *raft.Raft { return s.rsm.Raft() }

// Kill stops the replica.
func (s *Server) Kill() { s.rsm.Kill() }

// Command commits a controller operation through Raft and returns its result.
func (s *Server) Command(args *CommandArgs, reply *CommandReply) {
	reply.Leader = -1
	cmd, err := json.Marshal(args)
	if err != nil {
		reply.Err = ErrBadRequest
		return
	}
	res, err := s.rsm.Submit(cmd)
	switch {
	case err == nil:
		var r result
		if jerr := json.Unmarshal(res, &r); jerr != nil {
			reply.Err = ErrBadRequest
			return
		}
		reply.Err, reply.Config = r.Err, r.Config
	case errors.Is(err, rsm.ErrTimeout):
		reply.Err = ErrTimeout
	default:
		reply.Err = ErrWrongLeader
		reply.Leader = s.rsm.LeaderHint()
	}
}
