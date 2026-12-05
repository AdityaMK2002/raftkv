package transport

import (
	"encoding/json"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// Network is a simulated network connecting named nodes inside one process.
//
// Every message is JSON-encoded and decoded exactly as it would be on the
// wire, so nodes never share memory through RPC arguments. The network can be
// made unreliable (random delay and message loss in both directions),
// partitioned, or have nodes disconnected, which lets tests reproduce the
// failure modes a real deployment sees: crashed machines, split brains, and
// lost or reordered packets.
type Network struct {
	mu       sync.Mutex
	rng      *rand.Rand
	reliable bool
	reorder  bool
	servers  map[string]*Mux
	disabled map[string]bool
	blocked  map[link]bool
	calls    atomic.Int64
}

type link struct{ from, to string }

// NewNetwork creates a reliable network. The seed makes fault injection
// reproducible.
func NewNetwork(seed int64) *Network {
	return &Network{
		rng:      rand.New(rand.NewSource(seed)),
		reliable: true,
		servers:  make(map[string]*Mux),
		disabled: make(map[string]bool),
		blocked:  make(map[link]bool),
	}
}

// SetReliable toggles random delay and ~10% message loss on each direction.
func (n *Network) SetReliable(reliable bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.reliable = reliable
}

// SetLongReordering makes some replies arrive much later than others, so
// messages can overtake each other.
func (n *Network) SetLongReordering(on bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.reorder = on
}

// AddServer attaches (or replaces) the node reachable under name. Replies from
// a previous incarnation registered under the same name are discarded.
func (n *Network) AddServer(name string, mux *Mux) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.servers[name] = mux
}

// RemoveServer detaches the node, as if its machine crashed.
func (n *Network) RemoveServer(name string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.servers, name)
}

// Disconnect isolates a node from everyone else in both directions while
// leaving it running.
func (n *Network) Disconnect(name string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.disabled[name] = true
}

// Connect undoes Disconnect.
func (n *Network) Connect(name string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.disabled, name)
}

// Partition blocks all traffic between nodes that belong to different groups.
// Nodes not listed in any group, and external clients (those dialled with an
// empty "from"), are unaffected. Calling Partition again replaces the
// previous partitioning.
func (n *Network) Partition(groups ...[]string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked = make(map[link]bool)
	for i, a := range groups {
		for j, b := range groups {
			if i == j {
				continue
			}
			for _, x := range a {
				for _, y := range b {
					n.blocked[link{x, y}] = true
				}
			}
		}
	}
}

// Heal removes every partition and reconnects every node.
func (n *Network) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked = make(map[link]bool)
	n.disabled = make(map[string]bool)
}

// CallCount returns the total number of RPCs attempted so far.
func (n *Network) CallCount() int64 { return n.calls.Load() }

// Dial returns a Client that sends requests from the node named from (use ""
// for an external client) to the node named to.
func (n *Network) Dial(from, to string) Client {
	return &memClient{net: n, from: from, to: to}
}

// Dialer returns a Dialer bound to the sender name from.
func (n *Network) Dialer(from string) Dialer {
	return func(to string) Client { return n.Dial(from, to) }
}

func (n *Network) routeLocked(from, to string) (*Mux, bool) {
	mux, ok := n.servers[to]
	if !ok || n.disabled[to] {
		return nil, false
	}
	if from != "" {
		if n.disabled[from] || n.blocked[link{from, to}] {
			return nil, false
		}
	}
	return mux, true
}

type memClient struct {
	net      *Network
	from, to string
}

func ms(n int) time.Duration { return time.Duration(n) * time.Millisecond }

func (c *memClient) Call(method string, args, reply any) error {
	n := c.net
	n.calls.Add(1)

	body, err := json.Marshal(args)
	if err != nil {
		return err
	}

	n.mu.Lock()
	mux, ok := n.routeLocked(c.from, c.to)
	failDelay := ms(10 + n.rng.Intn(30))
	var reqDelay, repDelay time.Duration
	var dropReq, dropRep bool
	if !n.reliable {
		reqDelay = ms(n.rng.Intn(27))
		repDelay = ms(n.rng.Intn(27))
		dropReq = n.rng.Intn(1000) < 100
		dropRep = n.rng.Intn(1000) < 100
	}
	if n.reorder && n.rng.Intn(900) < 300 {
		repDelay += ms(20 + n.rng.Intn(280))
	}
	n.mu.Unlock()

	if !ok {
		time.Sleep(failDelay)
		return ErrUnreachable
	}
	if reqDelay > 0 {
		time.Sleep(reqDelay)
	}
	if dropReq {
		time.Sleep(failDelay)
		return ErrUnreachable
	}

	respBody, herr := mux.Dispatch(method, body)

	// The reply is lost if the server crashed or was cut off while handling the
	// request, or if the network decides to drop it.
	n.mu.Lock()
	mux2, ok2 := n.routeLocked(c.from, c.to)
	n.mu.Unlock()
	if !ok2 || mux2 != mux || dropRep {
		time.Sleep(failDelay)
		return ErrUnreachable
	}
	if herr != nil {
		return herr
	}
	if repDelay > 0 {
		time.Sleep(repDelay)
	}
	return json.Unmarshal(respBody, reply)
}
