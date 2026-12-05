package shardkv

import (
	"fmt"
	"sync"
	"time"

	"github.com/your-username/raftkv/internal/kv"
	"github.com/your-username/raftkv/internal/rpcclient"
	"github.com/your-username/raftkv/internal/shardctrler"
	"github.com/your-username/raftkv/internal/transport"
)

// Clerk is the client library for the sharded store. It asks the controller
// which group owns a key's shard, talks to that group, and re-reads the
// configuration whenever a group says it no longer owns the shard.
//
// Requests carry a (client id, sequence number) pair that travels with the
// shard during migration, so retries are applied exactly once even if the
// shard moves in the middle. A Clerk issues one request at a time.
type Clerk struct {
	ctrler *shardctrler.Clerk
	dial   transport.Dialer
	id     int64

	mu      sync.Mutex
	seq     int64
	cfg     shardctrler.Config
	leaders map[int]int // gid -> index of last replica that answered as leader

	// Timeout bounds how long one operation keeps retrying. Default 30s.
	Timeout time.Duration
}

// NewClerk creates a client given the controller replicas and a dialer for
// reaching group replicas by name.
func NewClerk(controllers []transport.Client, dial transport.Dialer) *Clerk {
	return &Clerk{
		ctrler:  shardctrler.NewClerk(controllers),
		dial:    dial,
		id:      rpcclient.NewClientID(),
		leaders: make(map[int]int),
	}
}

// Get returns the value of key, or kv.ErrKeyNotFound.
func (c *Clerk) Get(key string) (string, error) {
	r, err := c.do(kv.OpGet, key, "")
	if err != nil {
		return "", err
	}
	if r.Err == ErrNoKey {
		return "", kv.ErrKeyNotFound
	}
	return r.Value, nil
}

// Put sets key to value.
func (c *Clerk) Put(key, value string) error {
	_, err := c.do(kv.OpPut, key, value)
	return err
}

// Append appends value to key's current value.
func (c *Clerk) Append(key, value string) error {
	_, err := c.do(kv.OpAppend, key, value)
	return err
}

// Delete removes key.
func (c *Clerk) Delete(key string) error {
	_, err := c.do(kv.OpDelete, key, "")
	return err
}

func (c *Clerk) do(op kv.OpType, key, value string) (*CommandReply, error) {
	if key == "" {
		return nil, fmt.Errorf("shardkv: empty key")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	args := &CommandArgs{ClientID: c.id, Seq: c.seq, Op: op, Key: key, Value: value}

	timeout := c.Timeout
	if timeout <= 0 {
		timeout = rpcclient.DefaultTimeout
	}
	deadline := time.Now().Add(timeout)
	shard := Key2Shard(key)

	for time.Now().Before(deadline) {
		gid := c.cfg.Shards[shard]
		if servers, ok := c.cfg.Groups[gid]; ok && gid != 0 {
			start := c.leaders[gid]
			jumps := 0
			for i := 0; i < len(servers); i++ {
				idx := (start + i) % len(servers)
				var reply CommandReply
				if err := c.dial(servers[idx]).Call(MethodCommand, args, &reply); err != nil {
					continue
				}
				switch reply.Err {
				case OK, ErrNoKey:
					c.leaders[gid] = idx
					return &reply, nil
				case ErrBadRequest:
					return nil, fmt.Errorf("shardkv: bad request (op=%q key=%q)", op, key)
				case ErrWrongGroup:
					goto refresh
				case ErrWrongLeader:
					if h := reply.Leader; h >= 0 && h < len(servers) && h != idx && jumps < len(servers) {
						jumps++
						i = -1 // restart the scan at the hinted leader
						start = h
					}
				}
			}
		}
	refresh:
		// Wrong group, no group yet, or nobody answered: wait a moment (a
		// migration may be in flight) and re-read the configuration.
		time.Sleep(40 * time.Millisecond)
		if cfg, err := c.ctrler.Query(-1); err == nil {
			c.cfg = cfg
		}
	}
	return nil, rpcclient.ErrUnavailable
}
