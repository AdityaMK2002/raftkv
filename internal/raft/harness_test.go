package raft_test

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/your-username/raftkv/internal/raft"
	"github.com/your-username/raftkv/internal/storage"
	"github.com/your-username/raftkv/internal/transport"
)

// harness runs a cluster of Raft nodes over the simulated network. Every node
// feeds a tiny "application" that records the commands it applies; the harness
// continuously checks that all nodes apply identical commands at identical
// indexes, which is Raft's State Machine Safety property.
type harness struct {
	t   *testing.T
	n   int
	net *transport.Network
	cfg raft.Config

	mu          sync.Mutex
	rafts       []*raft.Raft
	stores      []*storage.Memory
	connected   []bool
	stops       []chan struct{}
	applied     []map[int][]byte // per node: index -> command (no-ops omitted)
	lastApplied []int
	canon       map[int][]byte // first command seen at each index, across all nodes
	snapEvery   int
}

type snapState struct {
	Index int
	Cmds  map[int][]byte
}

func srvName(i int) string { return fmt.Sprintf("raft-%d", i) }

func newHarness(t *testing.T, n int, unreliable bool, snapEvery int) *harness {
	return newHarnessCfg(t, n, unreliable, snapEvery, raft.Config{})
}

func newHarnessCfg(t *testing.T, n int, unreliable bool, snapEvery int, cfg raft.Config) *harness {
	t.Helper()
	h := &harness{
		t:           t,
		n:           n,
		net:         transport.NewNetwork(rand.Int63()),
		cfg:         cfg,
		rafts:       make([]*raft.Raft, n),
		stores:      make([]*storage.Memory, n),
		connected:   make([]bool, n),
		stops:       make([]chan struct{}, n),
		applied:     make([]map[int][]byte, n),
		lastApplied: make([]int, n),
		canon:       make(map[int][]byte),
		snapEvery:   snapEvery,
	}
	h.net.SetReliable(!unreliable)
	for i := 0; i < n; i++ {
		h.stores[i] = storage.NewMemory()
		h.startServer(i)
	}
	t.Cleanup(h.cleanup)
	return h
}

func (h *harness) startServer(i int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.applied[i] = make(map[int][]byte)
	h.lastApplied[i] = 0
	if snap := h.stores[i].ReadSnapshot(); len(snap) > 0 {
		st := decodeSnap(snap)
		h.applied[i] = st.Cmds
		h.lastApplied[i] = st.Index
	}
	peers := make([]transport.Client, h.n)
	for j := range peers {
		peers[j] = h.net.Dial(srvName(i), srvName(j))
	}
	applyCh := make(chan raft.ApplyMsg)
	stop := make(chan struct{})
	h.stops[i] = stop
	rf := raft.New(h.cfg, i, peers, h.stores[i], applyCh)
	h.rafts[i] = rf
	mux := transport.NewMux()
	rf.RegisterRPC(mux)
	h.net.AddServer(srvName(i), mux)
	h.net.Connect(srvName(i))
	h.connected[i] = true
	go h.applyLoop(i, rf, applyCh, stop)
}

func decodeSnap(b []byte) snapState {
	var st snapState
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&st); err != nil {
		panic(err)
	}
	if st.Cmds == nil {
		st.Cmds = make(map[int][]byte)
	}
	return st
}

func (h *harness) applyLoop(i int, rf *raft.Raft, ch <-chan raft.ApplyMsg, stop <-chan struct{}) {
	for {
		var msg raft.ApplyMsg
		select {
		case msg = <-ch:
		case <-stop:
			return
		}

		if msg.SnapshotValid {
			st := decodeSnap(msg.Snapshot)
			h.mu.Lock()
			for idx, cmd := range st.Cmds {
				h.record(i, idx, cmd)
			}
			h.applied[i] = st.Cmds
			h.lastApplied[i] = msg.SnapshotIndex
			h.mu.Unlock()
			continue
		}
		if !msg.CommandValid {
			continue
		}

		h.mu.Lock()
		if msg.CommandIndex != h.lastApplied[i]+1 {
			h.t.Errorf("server %d applied index %d, expected %d", i, msg.CommandIndex, h.lastApplied[i]+1)
		}
		if len(msg.Command) > 0 {
			h.record(i, msg.CommandIndex, msg.Command)
			h.applied[i][msg.CommandIndex] = msg.Command
		}
		h.lastApplied[i] = msg.CommandIndex
		var snap []byte
		if h.snapEvery > 0 && msg.CommandIndex%h.snapEvery == 0 {
			cmds := make(map[int][]byte, len(h.applied[i]))
			for k, v := range h.applied[i] {
				cmds[k] = v
			}
			var buf bytes.Buffer
			_ = gob.NewEncoder(&buf).Encode(snapState{Index: msg.CommandIndex, Cmds: cmds})
			snap = buf.Bytes()
		}
		h.mu.Unlock()
		if snap != nil {
			rf.Snapshot(msg.CommandIndex, snap)
		}
	}
}

// record checks (with h.mu held) that command is what every other node applied
// at index.
func (h *harness) record(server, index int, command []byte) {
	if prev, ok := h.canon[index]; ok && !bytes.Equal(prev, command) {
		h.t.Errorf("server %d applied %q at index %d but another server applied %q", server, command, index, prev)
		return
	}
	h.canon[index] = command
}

func (h *harness) cleanup() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for i, rf := range h.rafts {
		if rf != nil {
			rf.Kill()
			close(h.stops[i])
			h.net.RemoveServer(srvName(i))
		}
	}
}

func (h *harness) disconnect(i int) {
	h.mu.Lock()
	h.connected[i] = false
	h.mu.Unlock()
	h.net.Disconnect(srvName(i))
}

func (h *harness) connect(i int) {
	h.mu.Lock()
	h.connected[i] = true
	h.mu.Unlock()
	h.net.Connect(srvName(i))
}

// crash kills node i, keeping a copy of its durable storage for restart.
func (h *harness) crash(i int) {
	h.net.RemoveServer(srvName(i))
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.rafts[i] == nil {
		return
	}
	h.rafts[i].Kill()
	close(h.stops[i])
	h.rafts[i] = nil
	h.stores[i] = h.stores[i].Clone()
	h.connected[i] = false
}

func (h *harness) restart(i int) {
	h.crash(i)
	h.startServer(i)
}

func (h *harness) state(i int) (term int, leader bool) {
	h.mu.Lock()
	rf := h.rafts[i]
	h.mu.Unlock()
	if rf == nil {
		return -1, false
	}
	return rf.GetState()
}

func (h *harness) checkOneLeader() int {
	h.t.Helper()
	for iter := 0; iter < 10; iter++ {
		time.Sleep(time.Duration(450+rand.Intn(100)) * time.Millisecond)
		leaders := make(map[int][]int)
		for i := 0; i < h.n; i++ {
			h.mu.Lock()
			up := h.connected[i]
			h.mu.Unlock()
			if !up {
				continue
			}
			if term, isLeader := h.state(i); isLeader {
				leaders[term] = append(leaders[term], i)
			}
		}
		last := -1
		for term, ls := range leaders {
			if len(ls) > 1 {
				h.t.Fatalf("term %d has %d leaders: %v", term, len(ls), ls)
			}
			if term > last {
				last = term
			}
		}
		if len(leaders) != 0 {
			return leaders[last][0]
		}
	}
	h.t.Fatalf("expected one leader, got none")
	return -1
}

func (h *harness) checkTerms() int {
	h.t.Helper()
	term := -1
	for i := 0; i < h.n; i++ {
		h.mu.Lock()
		up := h.connected[i]
		h.mu.Unlock()
		if !up {
			continue
		}
		xterm, _ := h.state(i)
		if term == -1 {
			term = xterm
		} else if term != xterm {
			h.t.Fatalf("servers disagree on term: %d vs %d", term, xterm)
		}
	}
	return term
}

func (h *harness) checkNoLeader() {
	h.t.Helper()
	for i := 0; i < h.n; i++ {
		h.mu.Lock()
		up := h.connected[i]
		h.mu.Unlock()
		if up {
			if _, isLeader := h.state(i); isLeader {
				h.t.Fatalf("server %d claims to be leader without a quorum", i)
			}
		}
	}
}

// nCommitted reports how many nodes have applied index and what they applied.
func (h *harness) nCommitted(index int) (int, []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	count := 0
	var cmd []byte
	for i := 0; i < h.n; i++ {
		if c, ok := h.applied[i][index]; ok {
			if count > 0 && !bytes.Equal(c, cmd) {
				h.t.Errorf("committed values at index %d differ: %q vs %q", index, cmd, c)
			}
			count++
			cmd = c
		}
	}
	return count, cmd
}

// one submits cmd, retrying across leaders, and waits until at least expected
// nodes have applied it. It returns the log index.
func (h *harness) one(cmd string, expected int, retry bool) int {
	h.t.Helper()
	want := []byte(cmd)
	start := time.Now()
	next := 0
	for time.Since(start) < 15*time.Second {
		index := -1
		for k := 0; k < h.n; k++ {
			next = (next + 1) % h.n
			h.mu.Lock()
			var rf *raft.Raft
			if h.connected[next] {
				rf = h.rafts[next]
			}
			h.mu.Unlock()
			if rf == nil {
				continue
			}
			if idx, _, ok := rf.Start(want); ok {
				index = idx
				break
			}
		}
		if index == -1 {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		t1 := time.Now()
		for time.Since(t1) < 3*time.Second {
			if nd, got := h.nCommitted(index); nd > 0 && nd >= expected && bytes.Equal(got, want) {
				return index
			}
			time.Sleep(20 * time.Millisecond)
		}
		if !retry {
			h.t.Fatalf("one(%q) failed to reach agreement", cmd)
		}
	}
	h.t.Fatalf("one(%q) failed to reach agreement within the deadline", cmd)
	return -1
}

// leaderOf returns the index of a connected node that believes it is leader,
// or -1.
func (h *harness) leaderOf() int {
	for i := 0; i < h.n; i++ {
		h.mu.Lock()
		up := h.connected[i]
		h.mu.Unlock()
		if up {
			if _, isLeader := h.state(i); isLeader {
				return i
			}
		}
	}
	return -1
}

func (h *harness) status(i int) raft.Status {
	h.mu.Lock()
	rf := h.rafts[i]
	h.mu.Unlock()
	return rf.Status()
}

func (h *harness) stateSize(i int) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.stores[i].RaftStateSize()
}

func (h *harness) snapshotSize(i int) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.stores[i].SnapshotSize()
}
