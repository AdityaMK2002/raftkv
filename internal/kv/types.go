// Package kv is a linearizable, fault-tolerant key-value store replicated with
// Raft. A group of kv.Server replicas holds a complete copy of the data; every
// operation, including reads, is committed through the Raft log before it
// takes effect, which makes the store linearizable.
package kv

import "errors"

// OpType identifies a key-value operation.
type OpType string

// Supported operations.
const (
	OpGet    OpType = "get"
	OpPut    OpType = "put"
	OpAppend OpType = "append"
	OpDelete OpType = "delete"
)

// Err is the error code carried in a CommandReply. The empty string means success.
type Err string

// Error codes.
const (
	OK             Err = ""
	ErrNoKey       Err = "ErrNoKey"
	ErrWrongLeader Err = "ErrWrongLeader"
	ErrTimeout     Err = "ErrTimeout"
	ErrBadRequest  Err = "ErrBadRequest"
)

// ErrKeyNotFound is returned by Clerk.Get when the key does not exist.
var ErrKeyNotFound = errors.New("kv: key not found")

// MethodCommand is the RPC method served by a kv.Server.
const MethodCommand = "KV.Command"

// CommandArgs is a client request. ClientID and Seq implement exactly-once
// semantics across retries; ClientID 0 disables deduplication.
type CommandArgs struct {
	ClientID int64
	Seq      int64
	Op       OpType
	Key      string
	Value    string
}

// CommandReply is the server's answer.
type CommandReply struct {
	Err   Err
	Value string
	// Leader is the replica the server believes is leader (-1 if unknown); it
	// is only meaningful when Err is ErrWrongLeader.
	Leader int
}

// Valid reports whether the request is well formed.
func (a *CommandArgs) Valid() bool {
	switch a.Op {
	case OpGet, OpPut, OpAppend, OpDelete:
		return a.Key != ""
	}
	return false
}
