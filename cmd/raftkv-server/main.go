// Command raftkv-server runs one node of a raftkv cluster.
//
// A KV cluster is three or five nodes started with the same --peers list:
//
//	raftkv-server --id 0 --addr 127.0.0.1:7000 --peers 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 --data-dir data/n0
//
// A sharded deployment adds a controller cluster (--role shardctrler) and one
// or more replica groups (--role shardkv --gid N --ctrler ...). See the README.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/your-username/raftkv/internal/node"
	"github.com/your-username/raftkv/internal/raft"
)

func main() {
	var (
		role        = flag.String("role", "kv", "service to run: kv, shardctrler or shardkv")
		id          = flag.Int("id", 0, "this node's index in --peers")
		addr        = flag.String("addr", "", "host:port to listen on (defaults to the --peers entry for --id)")
		peers       = flag.String("peers", "", "comma-separated addresses of all replicas in this node's group, in id order")
		dataDir     = flag.String("data-dir", "", "directory for durable state (empty: in-memory, lost on exit)")
		maxState    = flag.Int("max-raft-state", 1<<20, "snapshot once the Raft log exceeds this many bytes (0 disables)")
		gid         = flag.Int("gid", 0, "replica group id (shardkv only)")
		ctrlers     = flag.String("ctrler", "", "comma-separated shard controller addresses (shardkv only)")
		electionMin = flag.Duration("election-timeout-min", 200*time.Millisecond, "minimum election timeout")
		electionMax = flag.Duration("election-timeout-max", 400*time.Millisecond, "maximum election timeout")
		heartbeat   = flag.Duration("heartbeat", 50*time.Millisecond, "leader heartbeat interval")
		logLevel    = flag.String("log-level", "info", "log level: debug, info, warn or error")
	)
	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "Usage: %s [flags]\n\nRuns one raftkv node.\n\nFlags:\n", os.Args[0])
		flag.PrintDefaults()
	}
	flag.Parse()

	var level slog.Level
	if err := level.UnmarshalText([]byte(*logLevel)); err != nil {
		fatalf("invalid --log-level %q", *logLevel)
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	peerList := splitList(*peers)
	if len(peerList) == 0 {
		fatalf("--peers is required")
	}
	listen := *addr
	if listen == "" && *id >= 0 && *id < len(peerList) {
		listen = peerList[*id]
	}

	cfg := node.Config{
		Role:         node.Role(*role),
		ID:           *id,
		Addr:         listen,
		Peers:        peerList,
		DataDir:      *dataDir,
		MaxRaftState: *maxState,
		GID:          *gid,
		Controllers:  splitList(*ctrlers),
		Raft: raft.Config{
			ElectionTimeoutMin: *electionMin,
			ElectionTimeoutMax: *electionMax,
			HeartbeatInterval:  *heartbeat,
			Logger:             logger,
		},
		Logger: logger,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := node.Run(ctx, cfg); err != nil {
		logger.Error("node failed", "err", err)
		os.Exit(1)
	}
}

func splitList(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "raftkv-server: "+format+"\n", args...)
	os.Exit(2)
}
