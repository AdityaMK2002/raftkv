// Package node turns the library packages into a runnable server process: it
// wires a replica of the chosen role to durable file storage and an HTTP
// listener that serves the RPC protocol between nodes and clients, a REST API
// for the key-value role, and status/health endpoints.
package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/your-username/raftkv/internal/kv"
	"github.com/your-username/raftkv/internal/raft"
	"github.com/your-username/raftkv/internal/rsm"
	"github.com/your-username/raftkv/internal/shardctrler"
	"github.com/your-username/raftkv/internal/shardkv"
	"github.com/your-username/raftkv/internal/storage"
	"github.com/your-username/raftkv/internal/transport"
)

// Role selects which service a node runs.
type Role string

// Supported roles.
const (
	// RoleKV runs one replica of a single replicated key-value group.
	RoleKV Role = "kv"
	// RoleController runs one replica of the shard controller.
	RoleController Role = "shardctrler"
	// RoleShard runs one replica of a shard group in the sharded store.
	RoleShard Role = "shardkv"
)

// Config describes one node.
type Config struct {
	Role Role
	// ID is this node's index in Peers.
	ID int
	// Addr is the host:port to listen on.
	Addr string
	// Peers are the addresses of every replica of this node's Raft group, in
	// replica-id order (including this node).
	Peers []string
	// DataDir is where Raft state and snapshots are stored. Empty means
	// in-memory storage, which loses everything on exit.
	DataDir string
	// MaxRaftState triggers snapshots once the Raft state exceeds this many
	// bytes. Zero disables snapshotting.
	MaxRaftState int

	// GID is the replica group id (RoleShard only).
	GID int
	// Controllers are the shard controller addresses (RoleShard only).
	Controllers []string

	// Raft tunes election and heartbeat timing.
	Raft raft.Config
	// RPCTimeout bounds each node-to-node RPC. Default 2s.
	RPCTimeout time.Duration
	// Logger receives operational logs. Default slog.Default().
	Logger *slog.Logger
}

func (c *Config) validate() error {
	if c.ID < 0 || c.ID >= len(c.Peers) {
		return fmt.Errorf("node: id %d is outside the %d peers", c.ID, len(c.Peers))
	}
	if c.Addr == "" {
		return errors.New("node: listen address is required")
	}
	switch c.Role {
	case RoleKV, RoleController:
	case RoleShard:
		if c.GID <= 0 {
			return errors.New("node: shardkv requires a positive gid")
		}
		if len(c.Controllers) == 0 {
			return errors.New("node: shardkv requires controller addresses")
		}
	default:
		return fmt.Errorf("node: unknown role %q", c.Role)
	}
	if c.RPCTimeout <= 0 {
		c.RPCTimeout = 2 * time.Second
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	return nil
}

// service abstracts what differs between roles.
type service struct {
	kill   func()
	status func() any
	routes func(mux *http.ServeMux)
}

// Run starts the node and blocks until ctx is cancelled or the listener fails.
// On cancellation it drains in-flight requests and stops the replica.
func Run(ctx context.Context, cfg Config) error {
	if err := cfg.validate(); err != nil {
		return err
	}
	log := cfg.Logger.With("role", string(cfg.Role), "id", cfg.ID, "addr", cfg.Addr)

	var store storage.Storage
	if cfg.DataDir == "" {
		log.Warn("no data directory given: state is held in memory and will be lost on exit")
		store = storage.NewMemory()
	} else {
		fs, err := storage.OpenFile(cfg.DataDir)
		if err != nil {
			return err
		}
		store = fs
		log.Info("using durable storage", "dir", cfg.DataDir, "recovered_bytes", fs.RaftStateSize())
	}

	dial := transport.HTTPDialer(cfg.RPCTimeout)
	peers := make([]transport.Client, len(cfg.Peers))
	for i, addr := range cfg.Peers {
		peers[i] = dial(addr)
	}
	rcfg := rsm.Config{Raft: cfg.Raft, MaxRaftState: cfg.MaxRaftState}
	rpcMux := transport.NewMux()

	var svc service
	switch cfg.Role {
	case RoleKV:
		srv := kv.NewServer(kv.ServerConfig{ID: cfg.ID, Peers: peers, Storage: store, RSM: rcfg})
		srv.RegisterRPC(rpcMux)
		svc = service{
			kill:   srv.Kill,
			status: func() any { return map[string]any{"raft": srv.Raft().Status()} },
			routes: func(mux *http.ServeMux) { registerREST(mux, srv, cfg.Peers) },
		}
	case RoleController:
		srv := shardctrler.NewServer(shardctrler.ServerConfig{ID: cfg.ID, Peers: peers, Storage: store, RSM: rcfg})
		srv.RegisterRPC(rpcMux)
		svc = service{
			kill:   srv.Kill,
			status: func() any { return map[string]any{"raft": srv.Raft().Status()} },
		}
	case RoleShard:
		srv := shardkv.NewServer(shardkv.ServerConfig{
			GID: cfg.GID, ID: cfg.ID, Peers: peers, Storage: store, RSM: rcfg,
			Controllers: cfg.Controllers, Dialer: dial,
		})
		srv.RegisterRPC(rpcMux)
		svc = service{
			kill: srv.Kill,
			status: func() any {
				info := srv.Info()
				states := make([]string, len(info.Shards))
				for i, s := range info.Shards {
					states[i] = s.String()
				}
				return map[string]any{
					"gid": info.GID, "config_num": info.ConfigNum, "shards": states,
					"keys": info.Keys, "raft": info.Raft,
				}
			},
		}
	}

	httpMux := http.NewServeMux()
	httpMux.Handle(transport.RPCPath, transport.HTTPHandler(rpcMux))
	httpMux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	httpMux.HandleFunc("GET /v1/status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, svc.status())
	})
	if svc.routes != nil {
		svc.routes(httpMux)
	}

	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		svc.kill()
		return fmt.Errorf("node: listening on %s: %w", cfg.Addr, err)
	}
	hs := &http.Server{Handler: httpMux, ReadHeaderTimeout: 5 * time.Second}
	errCh := make(chan error, 1)
	go func() { errCh <- hs.Serve(ln) }()
	log.Info("node started")

	select {
	case <-ctx.Done():
	case err := <-errCh:
		svc.kill()
		return err
	}

	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = hs.Shutdown(shutdownCtx)
	svc.kill()
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}
