// Package rsm turns a Raft group into a replicated state machine.
//
// It sits between Raft (which agrees on an ordered log of opaque commands) and
// a service such as the key-value store. It feeds committed commands to the
// service in order, lets request handlers wait for "their" command to be
// applied and learn its result, and takes snapshots when the Raft log grows
// too large.
//
// Services implement StateMachine, which must be deterministic: every replica
// applying the same commands in the same order has to end in the same state.
package rsm

import (
	"bytes"
	"encoding/gob"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/your-username/raftkv/internal/raft"
	"github.com/your-username/raftkv/internal/storage"
	"github.com/your-username/raftkv/internal/transport"
)

var (
	// ErrWrongLeader means this replica is not (or is no longer) the leader.
	// The command may still end up committed by another leader.
	ErrWrongLeader = errors.New("rsm: not the leader")
	// ErrTimeout means the command was not applied in time. It may still be
	// applied later; callers must be prepared to retry idempotently.
	ErrTimeout = errors.New("rsm: timed out waiting for commit")
	// ErrKilled means the replica has been shut down.
	ErrKilled = errors.New("rsm: shut down")
)

// StateMachine is the deterministic service replicated by Raft. All three
// methods are invoked from a single goroutine and never concurrently.
type StateMachine interface {
	// Apply executes a committed command and returns its result.
	Apply(command []byte) []byte
	// Snapshot serialises the complete state.
	Snapshot() []byte
	// Restore replaces the state with a snapshot produced by Snapshot.
	Restore(snapshot []byte)
}

// Config configures an RSM.
type Config struct {
	// Raft tunes the underlying Raft node.
	Raft raft.Config
	// MaxRaftState triggers a snapshot once the persisted Raft state exceeds
	// this many bytes. Zero or negative disables snapshotting.
	MaxRaftState int
	// SubmitTimeout bounds how long Submit waits for a command to apply.
	// Default 2s.
	SubmitTimeout time.Duration
}

// RSM couples a Raft node with a StateMachine.
type RSM struct {
	cfg     Config
	rf      *raft.Raft
	sm      StateMachine
	applyCh chan raft.ApplyMsg
	done    chan struct{}

	mu          sync.Mutex // guards waiters and lastApplied
	waiters     map[int]*waiter
	lastApplied int
}

type outcome struct {
	result []byte
	err    error
}

type waiter struct {
	term int
	ch   chan outcome // buffered: the apply loop never blocks on a waiter
}

// snapshotEnvelope is what Raft stores as the snapshot: the service's own
// snapshot plus the log index it corresponds to.
type snapshotEnvelope struct {
	LastApplied int
	State       []byte
}

// New creates the Raft node, restores the state machine from any snapshot in
// store, and starts applying committed commands.
func New(cfg Config, me int, peers []transport.Client, store storage.Storage, sm StateMachine) *RSM {
	if cfg.SubmitTimeout <= 0 {
		cfg.SubmitTimeout = 2 * time.Second
	}
	r := &RSM{
		cfg:     cfg,
		sm:      sm,
		applyCh: make(chan raft.ApplyMsg),
		done:    make(chan struct{}),
		waiters: make(map[int]*waiter),
	}
	if snap := store.ReadSnapshot(); len(snap) > 0 {
		env := decodeEnvelope(snap)
		sm.Restore(env.State)
		r.lastApplied = env.LastApplied
	}
	r.rf = raft.New(cfg.Raft, me, peers, store, r.applyCh)
	go r.applyLoop()
	return r
}

// Raft returns the underlying Raft node (for RPC registration and status).
func (r *RSM) Raft() *raft.Raft { return r.rf }

// Kill stops the replica.
func (r *RSM) Kill() {
	select {
	case <-r.done:
	default:
		close(r.done)
	}
	r.rf.Kill()
}

// LeaderHint returns the id of the node this replica believes is leader, or -1.
func (r *RSM) LeaderHint() int { return r.rf.Status().LeaderID }

// Submit proposes command and blocks until it has been applied on this replica,
// returning the StateMachine's result. It returns ErrWrongLeader if this
// replica is not the leader or loses leadership while waiting, and ErrTimeout
// if the command does not commit in time. Either way the command may still be
// applied later, so services must deduplicate retries.
func (r *RSM) Submit(command []byte) ([]byte, error) {
	r.mu.Lock()
	// Start and the waiter registration happen under r.mu so the apply loop
	// cannot deliver this index before the waiter exists.
	index, term, isLeader := r.rf.Start(command)
	if !isLeader {
		r.mu.Unlock()
		return nil, ErrWrongLeader
	}
	w := &waiter{term: term, ch: make(chan outcome, 1)}
	if old, ok := r.waiters[index]; ok {
		old.ch <- outcome{err: ErrWrongLeader} // its proposal was overwritten
	}
	r.waiters[index] = w
	r.mu.Unlock()

	timeout := time.NewTimer(r.cfg.SubmitTimeout)
	defer timeout.Stop()
	poll := time.NewTicker(25 * time.Millisecond)
	defer poll.Stop()
	for {
		select {
		case o := <-w.ch:
			return o.result, o.err
		case <-poll.C:
			if curTerm, leader := r.rf.GetState(); !leader || curTerm != term {
				r.abandon(index, w)
				return nil, ErrWrongLeader
			}
		case <-timeout.C:
			r.abandon(index, w)
			return nil, ErrTimeout
		case <-r.done:
			r.abandon(index, w)
			return nil, ErrKilled
		}
	}
}

func (r *RSM) abandon(index int, w *waiter) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.waiters[index] == w {
		delete(r.waiters, index)
	}
}

func (r *RSM) applyLoop() {
	for {
		var msg raft.ApplyMsg
		select {
		case msg = <-r.applyCh:
		case <-r.done:
			return
		}
		switch {
		case msg.SnapshotValid:
			r.installSnapshot(msg)
		case msg.CommandValid:
			r.applyCommand(msg)
		}
	}
}

func (r *RSM) applyCommand(msg raft.ApplyMsg) {
	r.mu.Lock()
	stale := msg.CommandIndex <= r.lastApplied
	r.mu.Unlock()
	if stale {
		return // already reflected in a restored snapshot
	}

	var result []byte
	if len(msg.Command) > 0 { // empty commands are leader no-ops
		result = r.sm.Apply(msg.Command)
	}

	r.mu.Lock()
	r.lastApplied = msg.CommandIndex
	if w, ok := r.waiters[msg.CommandIndex]; ok {
		delete(r.waiters, msg.CommandIndex)
		if w.term == msg.CommandTerm {
			w.ch <- outcome{result: result}
		} else {
			// A different command was committed at the index this request was
			// proposed for: leadership changed and the request was lost.
			w.ch <- outcome{err: ErrWrongLeader}
		}
	}
	r.mu.Unlock()

	if r.cfg.MaxRaftState > 0 && r.rf.RaftStateSize() >= r.cfg.MaxRaftState {
		r.rf.Snapshot(msg.CommandIndex, encodeEnvelope(msg.CommandIndex, r.sm.Snapshot()))
	}
}

func (r *RSM) installSnapshot(msg raft.ApplyMsg) {
	env := decodeEnvelope(msg.Snapshot)
	r.mu.Lock()
	if msg.SnapshotIndex <= r.lastApplied {
		r.mu.Unlock()
		return
	}
	r.mu.Unlock()

	r.sm.Restore(env.State)

	r.mu.Lock()
	defer r.mu.Unlock()
	r.lastApplied = msg.SnapshotIndex
	// Requests whose commands were skipped by the snapshot have unknown
	// outcomes; fail them so clients retry (retries are deduplicated).
	for idx, w := range r.waiters {
		if idx <= msg.SnapshotIndex {
			delete(r.waiters, idx)
			w.ch <- outcome{err: ErrWrongLeader}
		}
	}
}

func encodeEnvelope(lastApplied int, state []byte) []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(snapshotEnvelope{LastApplied: lastApplied, State: state}); err != nil {
		panic(fmt.Sprintf("rsm: encoding snapshot: %v", err))
	}
	return buf.Bytes()
}

func decodeEnvelope(b []byte) snapshotEnvelope {
	var env snapshotEnvelope
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(&env); err != nil {
		panic(fmt.Sprintf("rsm: decoding snapshot: %v", err))
	}
	return env
}
