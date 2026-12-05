package rsm_test

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/your-username/raftkv/internal/raft"
	"github.com/your-username/raftkv/internal/rsm"
	"github.com/your-username/raftkv/internal/storage"
	"github.com/your-username/raftkv/internal/transport"
)

// logSM is the simplest possible deterministic state machine: it records every
// command it is given, and answers each with the command's position.
type logSM struct {
	mu      sync.Mutex
	applied []string
}

func (s *logSM) Apply(cmd []byte) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.applied = append(s.applied, string(cmd))
	return []byte(strconv.Itoa(len(s.applied)))
}

func (s *logSM) Snapshot() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	var buf bytes.Buffer
	_ = gob.NewEncoder(&buf).Encode(s.applied)
	return buf.Bytes()
}

func (s *logSM) Restore(b []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.applied = nil
	_ = gob.NewDecoder(bytes.NewReader(b)).Decode(&s.applied)
}

func (s *logSM) list() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.applied...)
}

type rig struct {
	t      *testing.T
	net    *transport.Network
	cfg    rsm.Config
	mu     sync.Mutex
	rsms   []*rsm.RSM
	sms    []*logSM
	stores []*storage.Memory
}

func newRig(t *testing.T, cfg rsm.Config) *rig {
	r := &rig{t: t, net: transport.NewNetwork(1), cfg: cfg, rsms: make([]*rsm.RSM, 3), sms: make([]*logSM, 3), stores: make([]*storage.Memory, 3)}
	for i := 0; i < 3; i++ {
		r.stores[i] = storage.NewMemory()
		r.start(i)
	}
	t.Cleanup(func() {
		for i := range r.rsms {
			r.crash(i)
		}
	})
	return r
}

func (r *rig) name(i int) string { return fmt.Sprintf("n%d", i) }

func (r *rig) start(i int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	peers := make([]transport.Client, 3)
	for j := range peers {
		peers[j] = r.net.Dial(r.name(i), r.name(j))
	}
	sm := &logSM{}
	rs := rsm.New(r.cfg, i, peers, r.stores[i], sm)
	mux := transport.NewMux()
	rs.Raft().RegisterRPC(mux)
	r.net.AddServer(r.name(i), mux)
	r.net.Connect(r.name(i))
	r.rsms[i], r.sms[i] = rs, sm
}

func (r *rig) crash(i int) {
	r.net.RemoveServer(r.name(i))
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.rsms[i] != nil {
		r.rsms[i].Kill()
		r.rsms[i] = nil
		r.stores[i] = r.stores[i].Clone()
	}
}

func (r *rig) get(i int) *rsm.RSM {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.rsms[i]
}

func (r *rig) leader() int {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for i := 0; i < 3; i++ {
			if rs := r.get(i); rs != nil {
				if _, ok := rs.Raft().GetState(); ok {
					return i
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	r.t.Fatal("no leader")
	return -1
}

func (r *rig) waitFor(i int, n int) []string {
	r.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.mu.Lock()
		sm := r.sms[i]
		r.mu.Unlock()
		if l := sm.list(); len(l) >= n {
			return l
		}
		if time.Now().After(deadline) {
			r.t.Fatalf("replica %d applied only %d of %d commands", i, len(sm.list()), n)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestSubmitReturnsTheStateMachinesResult(t *testing.T) {
	r := newRig(t, rsm.Config{SubmitTimeout: time.Second})
	l := r.leader()
	for i := 1; i <= 5; i++ {
		res, err := r.get(l).Submit([]byte(fmt.Sprintf("cmd%d", i)))
		if err != nil || string(res) != strconv.Itoa(i) {
			t.Fatalf("submit %d: result %q, err %v", i, res, err)
		}
	}
}

func TestSubmitOnFollowerIsRefused(t *testing.T) {
	r := newRig(t, rsm.Config{SubmitTimeout: time.Second})
	l := r.leader()
	f := (l + 1) % 3
	if _, err := r.get(f).Submit([]byte("x")); !errors.Is(err, rsm.ErrWrongLeader) {
		t.Fatalf("expected ErrWrongLeader, got %v", err)
	}
}

func TestEveryReplicaAppliesTheSameCommandsInTheSameOrder(t *testing.T) {
	r := newRig(t, rsm.Config{SubmitTimeout: 2 * time.Second})
	l := r.leader()
	const n = 60
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, err := r.get(l).Submit([]byte(fmt.Sprintf("c%02d", i))); err != nil {
				t.Errorf("submit: %v", err)
			}
		}(i)
	}
	wg.Wait()
	a, b, c := r.waitFor(0, n), r.waitFor(1, n), r.waitFor(2, n)
	if !reflect.DeepEqual(a, b) || !reflect.DeepEqual(a, c) {
		t.Fatalf("replicas diverged:\n%v\n%v\n%v", a, b, c)
	}
	if len(a) != n {
		t.Fatalf("%d commands applied, want %d (each exactly once)", len(a), n)
	}
}

func TestStateIsRestoredFromSnapshotAfterRestart(t *testing.T) {
	r := newRig(t, rsm.Config{SubmitTimeout: time.Second, MaxRaftState: 600})
	l := r.leader()
	const n = 80
	for i := 0; i < n; i++ {
		if _, err := r.get(l).Submit([]byte(fmt.Sprintf("command-number-%03d", i))); err != nil {
			t.Fatal(err)
		}
	}
	want := r.waitFor(l, n)

	victim := (l + 1) % 3
	r.waitFor(victim, n)
	if r.stores[victim].SnapshotSize() == 0 {
		t.Fatal("no snapshot was taken despite the tiny MaxRaftState")
	}
	r.crash(victim)
	r.start(victim)
	got := r.waitFor(victim, n)
	if !reflect.DeepEqual(got[:n], want[:n]) {
		t.Fatalf("restored state differs from the leader's")
	}
	time.Sleep(200 * time.Millisecond)
	if after := r.sms[victim].list(); len(after) != len(want) {
		t.Fatalf("restart applied commands twice or lost some: %d vs %d", len(after), len(want))
	}
}

// A leader that is cut off must fail its callers instead of blocking them
// forever, and what it proposed must never be applied once the cluster heals.
func TestDeposedLeaderFailsPendingSubmits(t *testing.T) {
	r := newRig(t, rsm.Config{SubmitTimeout: 800 * time.Millisecond})
	l := r.leader()
	if _, err := r.get(l).Submit([]byte("before")); err != nil {
		t.Fatal(err)
	}
	r.net.Disconnect(r.name(l))

	start := time.Now()
	_, err := r.get(l).Submit([]byte("stranded"))
	if err == nil {
		t.Fatal("a stranded leader reported success without a quorum")
	}
	if !errors.Is(err, rsm.ErrTimeout) && !errors.Is(err, rsm.ErrWrongLeader) {
		t.Fatalf("unexpected error %v", err)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatalf("Submit blocked for %v", time.Since(start))
	}

	// The majority elects a new leader and carries on; then the old one rejoins.
	var newLeader int
	deadline := time.Now().Add(5 * time.Second)
	for {
		newLeader = -1
		for i := 0; i < 3; i++ {
			if i == l {
				continue
			}
			if _, ok := r.get(i).Raft().GetState(); ok {
				newLeader = i
			}
		}
		if newLeader >= 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if newLeader < 0 {
		t.Fatal("the majority never elected a new leader")
	}
	if _, err := r.get(newLeader).Submit([]byte("after")); err != nil {
		t.Fatal(err)
	}
	r.net.Connect(r.name(l))
	for i := 0; i < 3; i++ {
		r.waitFor(i, 2)
		time.Sleep(200 * time.Millisecond) // give any stray command time to show up
		got := r.sms[i].list()
		if !reflect.DeepEqual(got, []string{"before", "after"}) {
			t.Fatalf("replica %d applied %v; the stranded command must have been discarded", i, got)
		}
	}
}

func TestRaftConfigIsPassedThrough(t *testing.T) {
	r := newRig(t, rsm.Config{SubmitTimeout: time.Second, Raft: raft.Config{ElectionTimeoutMin: 100 * time.Millisecond, ElectionTimeoutMax: 200 * time.Millisecond}})
	start := time.Now()
	r.leader()
	if time.Since(start) > 2*time.Second {
		t.Fatalf("election took %v despite the short timeouts", time.Since(start))
	}
}
