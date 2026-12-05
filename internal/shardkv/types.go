// Package shardkv is the data plane of the sharded key-value store.
//
// Each replica group is an independent Raft group that serves the shards the
// shard controller currently assigns to it. When the configuration changes,
// groups migrate shards between themselves while continuing to serve the
// shards they keep, and even the migrating shards as soon as their data has
// arrived.
//
// Migration protocol, per shard that moves from group A to group B:
//
//  1. Both groups learn the new configuration through their own Raft log, so
//     every replica transitions at the same point in its command stream.
//     A marks the shard BePulled (it stops serving but keeps the data); B marks
//     it Pulling (it does not serve yet).
//  2. B's leader fetches the shard (data plus client sessions) from A with a
//     PullShards RPC and commits an InsertShards command; B's shard becomes
//     GCing and starts serving.
//  3. B's leader tells A to DeleteShards; A commits a delete and drops the data.
//  4. B commits ConfirmGC and the shard becomes plain Serving.
//
// A group only moves on to the next configuration once none of its shards is
// in a transitional state, so configurations are processed strictly in order.
package shardkv

import (
	"hash/fnv"

	"github.com/your-username/raftkv/internal/kv"
	"github.com/your-username/raftkv/internal/rsm"
	"github.com/your-username/raftkv/internal/shardctrler"
)

// NShards is the number of shards, fixed by the controller.
const NShards = shardctrler.NShards

// Key2Shard maps a key to its shard using FNV-1a, which spreads keys evenly
// regardless of their shape (unlike hashing only the first byte).
func Key2Shard(key string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % NShards)
}

// ShardState is a shard's role on one replica group.
type ShardState int

const (
	// Invalid: the shard is not owned by this group and no data is held.
	Invalid ShardState = iota
	// Serving: owned here and serving requests.
	Serving
	// Pulling: owned here under the current configuration, but the data has
	// not arrived from the previous owner yet; requests are refused.
	Pulling
	// BePulled: no longer owned here; the data is retained until the new owner
	// has fetched it and confirmed.
	BePulled
	// GCing: data installed here and being served; waiting for the previous
	// owner to delete its copy.
	GCing
)

func (s ShardState) String() string {
	switch s {
	case Invalid:
		return "invalid"
	case Serving:
		return "serving"
	case Pulling:
		return "pulling"
	case BePulled:
		return "be-pulled"
	case GCing:
		return "gc-ing"
	}
	return "unknown"
}

// Err is the error code carried in replies.
type Err string

// Error codes.
const (
	OK             Err = ""
	ErrNoKey       Err = "ErrNoKey"
	ErrWrongGroup  Err = "ErrWrongGroup"
	ErrWrongLeader Err = "ErrWrongLeader"
	ErrTimeout     Err = "ErrTimeout"
	ErrNotReady    Err = "ErrNotReady"
	ErrBadRequest  Err = "ErrBadRequest"
)

// RPC method names.
const (
	MethodCommand      = "ShardKV.Command"
	MethodPullShards   = "ShardKV.PullShards"
	MethodDeleteShards = "ShardKV.DeleteShards"
)

// CommandArgs is a client request for one key.
type CommandArgs struct {
	ClientID int64
	Seq      int64
	Op       kv.OpType
	Key      string
	Value    string
}

// CommandReply is the answer to a client request.
type CommandReply struct {
	Err    Err
	Value  string
	Leader int // hint, meaningful with ErrWrongLeader
}

// ShardData is the content of one shard: its keys and the session table that
// makes retried requests idempotent. Sessions travel with the shard so that a
// request retried against the new owner is still recognised as a duplicate.
type ShardData struct {
	Data     map[string]string
	Sessions rsm.Sessions
}

// PullArgs asks the previous owner for shards. ConfigNum is the requester's
// configuration number.
type PullArgs struct {
	ConfigNum int
	ShardIDs  []int
}

// PullReply carries the requested shards.
type PullReply struct {
	Err    Err
	Shards map[int]ShardData
}

// DeleteArgs tells the previous owner it may drop shards it handed over.
type DeleteArgs struct {
	ConfigNum int
	ShardIDs  []int
}

// DeleteReply acknowledges a DeleteShards request.
type DeleteReply struct {
	Err Err
}
