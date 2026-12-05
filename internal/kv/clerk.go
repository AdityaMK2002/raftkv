package kv

import (
	"fmt"
	"sync"
	"time"

	"github.com/your-username/raftkv/internal/rpcclient"
	"github.com/your-username/raftkv/internal/transport"
)

// Clerk is the client library for a KV group. It finds the leader, retries
// through leader changes and network failures, and tags each request with a
// (client id, sequence number) pair so the cluster applies every request
// exactly once even when it is retried.
//
// A Clerk issues one request at a time (its methods are serialised); create
// several Clerks for concurrency.
type Clerk struct {
	group *rpcclient.Group
	id    int64

	mu  sync.Mutex
	seq int64

	// Timeout bounds how long a single operation keeps retrying. Default 30s.
	Timeout time.Duration
}

// NewClerk creates a client for the replicas in servers, ordered by replica id.
func NewClerk(servers []transport.Client) *Clerk {
	return &Clerk{group: rpcclient.NewGroup(servers), id: rpcclient.NewClientID()}
}

// Get returns the value for key, or ErrKeyNotFound.
func (c *Clerk) Get(key string) (string, error) {
	reply, err := c.do(OpGet, key, "")
	if err != nil {
		return "", err
	}
	if reply.Err == ErrNoKey {
		return "", ErrKeyNotFound
	}
	return reply.Value, nil
}

// Put sets key to value.
func (c *Clerk) Put(key, value string) error {
	_, err := c.do(OpPut, key, value)
	return err
}

// Append appends value to the current value of key (creating it if absent).
func (c *Clerk) Append(key, value string) error {
	_, err := c.do(OpAppend, key, value)
	return err
}

// Delete removes key. Deleting a missing key is not an error.
func (c *Clerk) Delete(key string) error {
	_, err := c.do(OpDelete, key, "")
	return err
}

func (c *Clerk) do(op OpType, key, value string) (*CommandReply, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	args := &CommandArgs{ClientID: c.id, Seq: c.seq, Op: op, Key: key, Value: value}
	reply, err := rpcclient.Call(c.group, MethodCommand, args, c.Timeout, func(r *CommandReply) rpcclient.Verdict {
		switch r.Err {
		case ErrWrongLeader:
			return rpcclient.Verdict{Retry: true, Hint: r.Leader}
		case ErrTimeout:
			return rpcclient.Verdict{Retry: true, Hint: -1}
		}
		return rpcclient.Done
	})
	if err != nil {
		return nil, err
	}
	if reply.Err == ErrBadRequest {
		return nil, fmt.Errorf("kv: bad request (op=%q key=%q)", op, key)
	}
	return reply, nil
}
