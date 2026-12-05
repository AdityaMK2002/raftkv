// Package rpcclient implements the client half of "talk to a Raft group":
// find the leader by trying replicas, follow leader hints, back off, and retry
// until the request is answered or a deadline passes.
package rpcclient

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"sync"
	"time"

	"github.com/your-username/raftkv/internal/transport"
)

// ErrUnavailable is returned when no replica produced a final answer before
// the deadline, typically because there is no leader or no quorum.
var ErrUnavailable = errors.New("rpcclient: no replica answered before the deadline")

// DefaultTimeout is how long a call keeps retrying by default.
const DefaultTimeout = 30 * time.Second

// Verdict tells Call what to do with a reply.
type Verdict struct {
	// Retry is true if the reply is not final (wrong leader, timeout, ...).
	Retry bool
	// Hint is the index of the replica that is probably the leader, or -1.
	Hint int
}

// Done is the Verdict for a final reply.
var Done = Verdict{Hint: -1}

// Group is a set of replicas that together serve one Raft group.
type Group struct {
	servers []transport.Client

	mu     sync.Mutex
	leader int
}

// NewGroup wraps the replicas of a group. Their order must match the replicas'
// Raft ids so that leader hints can be followed.
func NewGroup(servers []transport.Client) *Group {
	return &Group{servers: servers}
}

// Size returns the number of replicas.
func (g *Group) Size() int { return len(g.servers) }

// Call sends args to method, trying replicas starting from the last known
// leader, until classify reports a final reply or timeout elapses (zero means
// DefaultTimeout).
func Call[R any](g *Group, method string, args any, timeout time.Duration, classify func(*R) Verdict) (*R, error) {
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	deadline := time.Now().Add(timeout)
	n := len(g.servers)

	g.mu.Lock()
	i := g.leader
	g.mu.Unlock()

	failures := 0
	for {
		var reply R
		err := g.servers[i].Call(method, args, &reply)
		next := (i + 1) % n
		if err == nil {
			v := classify(&reply)
			if !v.Retry {
				g.mu.Lock()
				g.leader = i
				g.mu.Unlock()
				return &reply, nil
			}
			if v.Hint >= 0 && v.Hint < n && v.Hint != i {
				next = v.Hint
			}
		}
		i = next
		failures++
		if time.Now().After(deadline) {
			return nil, ErrUnavailable
		}
		if failures%n == 0 {
			// Every replica has had a turn without success: wait for an
			// election to finish instead of spinning.
			time.Sleep(30 * time.Millisecond)
		}
	}
}

// NewClientID returns a random positive 63-bit client identifier.
func NewClientID() int64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	id := int64(binary.LittleEndian.Uint64(b[:]) >> 1)
	if id == 0 {
		id = 1
	}
	return id
}
