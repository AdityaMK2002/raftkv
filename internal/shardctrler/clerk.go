package shardctrler

import (
	"sync"
	"time"

	"github.com/your-username/raftkv/internal/rpcclient"
	"github.com/your-username/raftkv/internal/transport"
)

// Clerk is the client library for the shard controller. Like kv.Clerk it
// retries through failures and tags requests for exactly-once execution, and
// it serialises its calls.
type Clerk struct {
	group *rpcclient.Group
	id    int64

	mu  sync.Mutex
	seq int64

	// Timeout bounds how long one operation keeps retrying. Default 30s.
	Timeout time.Duration
}

// NewClerk creates a client for the controller replicas, ordered by replica id.
func NewClerk(servers []transport.Client) *Clerk {
	return &Clerk{group: rpcclient.NewGroup(servers), id: rpcclient.NewClientID()}
}

// Query returns configuration num, or the latest if num is negative or larger
// than the latest configuration number.
func (c *Clerk) Query(num int) (Config, error) {
	reply, err := c.do(&CommandArgs{Op: OpQuery, Num: num})
	if err != nil {
		return Config{}, err
	}
	return reply.Config, nil
}

// Join adds replica groups: a map from new group id to its replicas' names.
func (c *Clerk) Join(servers map[int][]string) error {
	_, err := c.do(&CommandArgs{Op: OpJoin, Servers: servers})
	return err
}

// Leave removes replica groups. Their shards are redistributed, but the
// departing groups must stay up until the shards have been handed over.
func (c *Clerk) Leave(gids []int) error {
	_, err := c.do(&CommandArgs{Op: OpLeave, GIDs: gids})
	return err
}

// Move assigns one shard to a group, overriding the balancer until the next
// Join or Leave.
func (c *Clerk) Move(shard, gid int) error {
	_, err := c.do(&CommandArgs{Op: OpMove, Shard: shard, GID: gid})
	return err
}

func (c *Clerk) do(args *CommandArgs) (*CommandReply, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	args.ClientID, args.Seq = c.id, c.seq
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
		return nil, ErrInvalid
	}
	return reply, nil
}
