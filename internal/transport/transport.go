// Package transport provides the RPC plumbing used by every layer of raftkv.
//
// The abstraction is deliberately tiny:
//
//   - A Client sends one request and waits for one reply (Call).
//   - A Mux is the server side: a registry of named, typed handlers.
//   - A Dialer turns a target name (an address, or a node name in the
//     simulated network) into a Client.
//
// Two implementations are provided. The in-memory Network (memnet.go) can drop,
// delay, reorder and partition messages and is what the test-suite uses to
// exercise Raft under hostile conditions. The HTTP transport (http.go) carries
// the very same JSON messages between real processes.
package transport

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
)

var (
	// ErrUnreachable is returned by Client.Call when the request or its reply
	// was lost, or the remote end is down. The caller cannot know whether the
	// remote handler ran.
	ErrUnreachable = errors.New("transport: endpoint unreachable")
	// ErrNoSuchMethod is returned when the remote end has no handler for the
	// requested method.
	ErrNoSuchMethod = errors.New("transport: no such method")
)

// Client is the calling side of an RPC connection to a single remote node.
type Client interface {
	// Call sends args to the named method and decodes the response into reply.
	// A nil error means a reply was received and decoded. Implementations must
	// be safe for concurrent use.
	Call(method string, args, reply any) error
}

// Dialer creates (or returns a cached) Client for the given target.
type Dialer func(target string) Client

// Handler processes one encoded request and returns an encoded response.
type Handler func(body []byte) ([]byte, error)

// Mux is a registry of RPC handlers keyed by method name.
type Mux struct {
	mu       sync.RWMutex
	handlers map[string]Handler
}

// NewMux returns an empty Mux.
func NewMux() *Mux {
	return &Mux{handlers: make(map[string]Handler)}
}

// Handle registers a raw handler for method, replacing any previous one.
func (m *Mux) Handle(method string, h Handler) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.handlers[method] = h
}

// Dispatch routes an encoded request to the handler registered for method.
func (m *Mux) Dispatch(method string, body []byte) ([]byte, error) {
	m.mu.RLock()
	h, ok := m.handlers[method]
	m.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrNoSuchMethod, method)
	}
	return h(body)
}

// Methods returns the registered method names (useful for debugging/tests).
func (m *Mux) Methods() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]string, 0, len(m.handlers))
	for k := range m.handlers {
		out = append(out, k)
	}
	return out
}

// Register installs a strongly typed handler. The request body is decoded into
// a fresh A, fn fills a fresh R, and R is encoded as the response.
//
//	transport.Register(mux, "Raft.RequestVote", rf.RequestVote)
func Register[A, R any](m *Mux, method string, fn func(args *A, reply *R)) {
	m.Handle(method, func(body []byte) ([]byte, error) {
		var args A
		if err := json.Unmarshal(body, &args); err != nil {
			return nil, fmt.Errorf("transport: decoding %s request: %w", method, err)
		}
		var reply R
		fn(&args, &reply)
		out, err := json.Marshal(&reply)
		if err != nil {
			return nil, fmt.Errorf("transport: encoding %s reply: %w", method, err)
		}
		return out, nil
	})
}
