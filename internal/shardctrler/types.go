// Package shardctrler is the control plane of the sharded key-value store.
//
// The key space is divided into NShards shards. The controller is itself a
// small Raft-replicated service that stores a numbered sequence of
// configurations, each saying which replica group owns every shard. Operators
// change the configuration with Join, Leave and Move; replica groups poll it
// and migrate shards accordingly.
package shardctrler

import (
	"errors"
	"sort"
)

// NShards is the number of shards the key space is divided into.
const NShards = 16

// Config describes shard ownership at one point in time.
type Config struct {
	// Num is the configuration number; the initial empty configuration is 0.
	Num int
	// Shards maps each shard to the group that owns it (0 means unassigned).
	Shards [NShards]int
	// Groups maps a group id to the network names of its replicas, ordered by
	// replica id.
	Groups map[int][]string
}

// Clone returns a deep copy.
func (c Config) Clone() Config {
	out := Config{Num: c.Num, Shards: c.Shards, Groups: make(map[int][]string, len(c.Groups))}
	for gid, servers := range c.Groups {
		out.Groups[gid] = append([]string(nil), servers...)
	}
	return out
}

// GIDs returns the group ids in ascending order.
func (c Config) GIDs() []int {
	gids := make([]int, 0, len(c.Groups))
	for gid := range c.Groups {
		gids = append(gids, gid)
	}
	sort.Ints(gids)
	return gids
}

// ShardsOf returns the shards owned by gid in ascending order.
func (c Config) ShardsOf(gid int) []int {
	var out []int
	for s, g := range c.Shards {
		if g == gid {
			out = append(out, s)
		}
	}
	return out
}

// OpType identifies a controller operation.
type OpType string

// Controller operations.
const (
	OpJoin  OpType = "join"
	OpLeave OpType = "leave"
	OpMove  OpType = "move"
	OpQuery OpType = "query"
)

// Err is the error code carried in a CommandReply.
type Err string

// Error codes.
const (
	OK             Err = ""
	ErrWrongLeader Err = "ErrWrongLeader"
	ErrTimeout     Err = "ErrTimeout"
	ErrBadRequest  Err = "ErrBadRequest"
)

// MethodCommand is the RPC method served by a controller replica.
const MethodCommand = "ShardCtrler.Command"

// ErrInvalid is returned by the clerk for requests the controller rejects.
var ErrInvalid = errors.New("shardctrler: invalid request")

// CommandArgs is a controller request. Only the fields relevant to Op are used.
type CommandArgs struct {
	ClientID int64
	Seq      int64
	Op       OpType

	Servers map[int][]string // join: new groups
	GIDs    []int            // leave: groups to remove
	Shard   int              // move
	GID     int              // move
	Num     int              // query: configuration number, -1 or too large for latest
}

// CommandReply is the controller's answer.
type CommandReply struct {
	Err    Err
	Config Config // query only
	Leader int    // hint, meaningful with ErrWrongLeader
}
