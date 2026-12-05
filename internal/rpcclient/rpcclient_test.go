package rpcclient

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/your-username/raftkv/internal/transport"
)

type reply struct {
	Code   string
	Leader int
}

// scripted answers each call from a fixed list of results.
type scripted struct {
	calls   atomic.Int64
	results []func() (reply, error)
}

func (s *scripted) Call(method string, args, out any) error {
	i := int(s.calls.Add(1)) - 1
	if i >= len(s.results) {
		i = len(s.results) - 1
	}
	r, err := s.results[i]()
	if err != nil {
		return err
	}
	*(out.(*reply)) = r
	return nil
}

func ok() (reply, error) { return reply{Code: "ok"}, nil }
func notLeader(hint int) func() (reply, error) {
	return func() (reply, error) { return reply{Code: "wrong-leader", Leader: hint}, nil }
}
func down() (reply, error) { return reply{}, transport.ErrUnreachable }

func classify(r *reply) Verdict {
	if r.Code == "wrong-leader" {
		return Verdict{Retry: true, Hint: r.Leader}
	}
	return Done
}

func TestCallSkipsDeadAndFollowerReplicas(t *testing.T) {
	a := &scripted{results: []func() (reply, error){down}}
	b := &scripted{results: []func() (reply, error){notLeader(-1)}}
	c := &scripted{results: []func() (reply, error){ok}}
	g := NewGroup([]transport.Client{a, b, c})
	r, err := Call(g, "m", nil, time.Second, classify)
	if err != nil || r.Code != "ok" {
		t.Fatalf("got %+v, %v", r, err)
	}
}

func TestCallFollowsLeaderHint(t *testing.T) {
	servers := make([]*scripted, 5)
	clients := make([]transport.Client, 5)
	for i := range servers {
		servers[i] = &scripted{results: []func() (reply, error){notLeader(3)}}
		clients[i] = servers[i]
	}
	servers[3].results = []func() (reply, error){ok}
	g := NewGroup(clients)
	if _, err := Call(g, "m", nil, time.Second, classify); err != nil {
		t.Fatal(err)
	}
	// Starting from replica 0: one wrong-leader answer, then straight to 3.
	for i, s := range servers {
		want := int64(0)
		if i == 0 || i == 3 {
			want = 1
		}
		if got := s.calls.Load(); got != want {
			t.Errorf("replica %d received %d calls, want %d (hint was not followed)", i, got, want)
		}
	}
}

func TestCallRemembersLeader(t *testing.T) {
	a := &scripted{results: []func() (reply, error){notLeader(-1)}}
	b := &scripted{results: []func() (reply, error){ok}}
	g := NewGroup([]transport.Client{a, b})
	for i := 0; i < 5; i++ {
		if _, err := Call(g, "m", nil, time.Second, classify); err != nil {
			t.Fatal(err)
		}
	}
	if a.calls.Load() != 1 {
		t.Fatalf("replica 0 was asked %d times; the leader should have been cached after the first call", a.calls.Load())
	}
}

func TestCallGivesUpAtDeadline(t *testing.T) {
	g := NewGroup([]transport.Client{
		&scripted{results: []func() (reply, error){down}},
		&scripted{results: []func() (reply, error){down}},
	})
	start := time.Now()
	_, err := Call(g, "m", nil, 150*time.Millisecond, classify)
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable, got %v", err)
	}
	if took := time.Since(start); took < 100*time.Millisecond || took > 2*time.Second {
		t.Fatalf("gave up after %v", took)
	}
}

func TestCallDoesNotSpinWhenNoLeader(t *testing.T) {
	a := &scripted{results: []func() (reply, error){notLeader(-1)}}
	b := &scripted{results: []func() (reply, error){notLeader(-1)}}
	g := NewGroup([]transport.Client{a, b})
	_, _ = Call(g, "m", nil, 300*time.Millisecond, classify)
	if total := a.calls.Load() + b.calls.Load(); total > 100 {
		t.Fatalf("%d calls in 300ms: the client is busy-looping instead of backing off", total)
	}
}

func TestClientIDsAreDistinctAndPositive(t *testing.T) {
	seen := map[int64]bool{}
	for i := 0; i < 1000; i++ {
		id := NewClientID()
		if id <= 0 {
			t.Fatalf("non-positive id %d", id)
		}
		if seen[id] {
			t.Fatalf("duplicate client id %d", id)
		}
		seen[id] = true
	}
}
