// Package raft is an implementation of the Raft consensus algorithm
// (Ongaro & Ousterhout, "In Search of an Understandable Consensus Algorithm").
//
// It implements leader election (with pre-vote), log replication with
// accelerated log backtracking, persistence, and log compaction via snapshots
// (InstallSnapshot). Membership changes are out of scope: the set of peers is
// fixed when a node is created.
//
// The package is deliberately transport- and application-agnostic. Commands
// are opaque byte slices, peers are transport.Client values, durable state
// lives behind storage.Storage, and committed entries are delivered, in order,
// on a channel.
package raft

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"log/slog"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/your-username/raftkv/internal/storage"
	"github.com/your-username/raftkv/internal/transport"
)

const tickInterval = 10 * time.Millisecond

// Raft is one node of a Raft group.
type Raft struct {
	mu sync.Mutex // guards every field below except where noted

	cfg     Config
	me      int
	peers   []transport.Client // indexed by node id; peers[me] is unused
	store   storage.Storage
	applyCh chan<- ApplyMsg
	log     *slog.Logger
	rng     *rand.Rand

	// Persistent state (written to storage before replying to any RPC).
	currentTerm int
	votedFor    int        // candidate voted for in currentTerm, or -1
	entries     []LogEntry // entries[0] is a sentinel for the snapshot boundary
	snapIndex   int        // index of the last entry covered by the snapshot
	snapTerm    int        // term of that entry (also entries[0].Term)
	snapshot    []byte     // latest snapshot; never mutated once stored
	dirty       bool       // persistent state changed since the last write

	// Volatile state.
	role              Role
	leaderID          int
	commitIndex       int
	lastApplied       int
	electionDeadline  time.Time
	lastLeaderContact time.Time

	// Leader-only volatile state, reinitialised on every election win.
	nextIndex  []int
	matchIndex []int

	// Apply pipeline.
	applyCond       *sync.Cond
	pendingSnapshot *ApplyMsg

	kick []chan struct{} // per-peer "replicate now" signal
	done chan struct{}
	dead atomic.Bool
}

// New creates a Raft node and starts its background goroutines. peers must
// have one entry per node in the group, indexed by node id; the entry for me
// is ignored. Committed entries are sent on applyCh; the receiver must keep
// draining it.
//
// If store already holds state from a previous run the node resumes from it.
func New(cfg Config, me int, peers []transport.Client, store storage.Storage, applyCh chan<- ApplyMsg) *Raft {
	cfg = cfg.withDefaults()
	rf := &Raft{
		cfg:        cfg,
		me:         me,
		peers:      peers,
		store:      store,
		applyCh:    applyCh,
		log:        cfg.Logger.With("node", me),
		rng:        rand.New(rand.NewSource(time.Now().UnixNano() + int64(me)*7919)),
		votedFor:   -1,
		leaderID:   -1,
		entries:    []LogEntry{{}},
		nextIndex:  make([]int, len(peers)),
		matchIndex: make([]int, len(peers)),
		kick:       make([]chan struct{}, len(peers)),
		done:       make(chan struct{}),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	for i := range rf.kick {
		rf.kick[i] = make(chan struct{}, 1)
	}

	rf.restore(store.ReadRaftState())
	rf.snapshot = store.ReadSnapshot()
	rf.commitIndex = rf.snapIndex
	rf.lastApplied = rf.snapIndex

	rf.mu.Lock()
	rf.resetElectionTimerLocked()
	rf.mu.Unlock()

	rf.log.Debug("started", "term", rf.currentTerm, "snapIndex", rf.snapIndex, "lastIndex", rf.lastIndexLocked())

	go rf.ticker()
	go rf.applier()
	for p := range peers {
		if p != me {
			go rf.replicator(p)
		}
	}
	return rf
}

// RegisterRPC installs this node's RPC handlers on mux.
func (rf *Raft) RegisterRPC(mux *transport.Mux) {
	transport.Register(mux, MethodRequestVote, rf.RequestVote)
	transport.Register(mux, MethodAppendEntries, rf.AppendEntries)
	transport.Register(mux, MethodInstallSnapshot, rf.InstallSnapshot)
}

// Start proposes command (which must be non-empty) for replication. It returns
// immediately: the command is committed only once it shows up on the apply
// channel at the returned index with the returned term. If this node is not
// the leader, isLeader is false and nothing is proposed.
func (rf *Raft) Start(command []byte) (index, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.killed() || rf.role != Leader {
		return -1, -1, false
	}
	rf.entries = append(rf.entries, LogEntry{Term: rf.currentTerm, Command: cloneBytes(command)})
	rf.dirty = true
	rf.persistIfDirtyLocked() // the leader's own copy counts towards the quorum
	idx := rf.lastIndexLocked()
	rf.matchIndex[rf.me] = idx
	rf.nextIndex[rf.me] = idx + 1
	rf.afterAppendLocked()
	return idx, rf.currentTerm, true
}

// GetState returns the node's current term and whether it believes it is the
// leader.
func (rf *Raft) GetState() (term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == Leader && !rf.killed()
}

// Status returns a snapshot of the node's internal state.
func (rf *Raft) Status() Status {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return Status{
		ID:            rf.me,
		Term:          rf.currentTerm,
		Role:          rf.role.String(),
		LeaderID:      rf.leaderID,
		CommitIndex:   rf.commitIndex,
		LastApplied:   rf.lastApplied,
		LastLogIndex:  rf.lastIndexLocked(),
		SnapshotIndex: rf.snapIndex,
		LogLength:     len(rf.entries) - 1,
	}
}

// RaftStateSize returns the size in bytes of the persisted Raft state (the log
// and metadata, not the snapshot).
func (rf *Raft) RaftStateSize() int { return rf.store.RaftStateSize() }

// Kill stops the node. It is safe to call more than once. After Kill the node
// neither answers RPCs nor persists anything.
func (rf *Raft) Kill() {
	if rf.dead.CompareAndSwap(false, true) {
		close(rf.done)
		rf.mu.Lock()
		rf.applyCond.Broadcast()
		rf.mu.Unlock()
	}
}

func (rf *Raft) killed() bool { return rf.dead.Load() }

// --- log helpers (callers hold rf.mu) ---------------------------------------

func (rf *Raft) lastIndexLocked() int { return rf.snapIndex + len(rf.entries) - 1 }

func (rf *Raft) lastTermLocked() int { return rf.entries[len(rf.entries)-1].Term }

// termAtLocked returns the term of the entry at index i, which must satisfy
// snapIndex <= i <= lastIndex.
func (rf *Raft) termAtLocked(i int) int { return rf.entries[i-rf.snapIndex].Term }

func (rf *Raft) majority() int { return len(rf.peers)/2 + 1 }

func (rf *Raft) lastIndexOfTermLocked(term int) int {
	for i := len(rf.entries) - 1; i >= 0; i-- {
		if rf.entries[i].Term == term {
			return rf.snapIndex + i
		}
		if rf.entries[i].Term < term {
			break
		}
	}
	return -1
}

func (rf *Raft) resetElectionTimerLocked() {
	span := int64(rf.cfg.ElectionTimeoutMax - rf.cfg.ElectionTimeoutMin)
	d := rf.cfg.ElectionTimeoutMin + time.Duration(rf.rng.Int63n(span+1))
	rf.electionDeadline = time.Now().Add(d)
}

// becomeFollowerLocked adopts term (if newer) and steps down to follower.
func (rf *Raft) becomeFollowerLocked(term int) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
		rf.dirty = true
	}
	if rf.role != Follower {
		rf.log.Debug("stepping down", "from", rf.role.String(), "term", rf.currentTerm)
		if rf.role == Leader {
			rf.resetElectionTimerLocked()
		}
		rf.role = Follower
	}
}

// --- persistence -------------------------------------------------------------

type persistentState struct {
	CurrentTerm int
	VotedFor    int
	SnapIndex   int
	Entries     []LogEntry
}

func (rf *Raft) encodeStateLocked() []byte {
	var buf bytes.Buffer
	err := gob.NewEncoder(&buf).Encode(persistentState{
		CurrentTerm: rf.currentTerm,
		VotedFor:    rf.votedFor,
		SnapIndex:   rf.snapIndex,
		Entries:     rf.entries,
	})
	if err != nil {
		panic(fmt.Sprintf("raft: encoding state: %v", err))
	}
	return buf.Bytes()
}

// persistIfDirtyLocked writes the persistent state if it changed. A node that
// cannot persist must not keep participating (it could vote twice after a
// restart), so a storage failure is fatal.
func (rf *Raft) persistIfDirtyLocked() {
	if !rf.dirty || rf.killed() {
		return
	}
	if err := rf.store.SaveRaftState(rf.encodeStateLocked()); err != nil {
		panic(fmt.Sprintf("raft: persisting state: %v", err))
	}
	rf.dirty = false
}

func (rf *Raft) persistWithSnapshotLocked() {
	if rf.killed() {
		return
	}
	if err := rf.store.SaveStateAndSnapshot(rf.encodeStateLocked(), rf.snapshot); err != nil {
		panic(fmt.Sprintf("raft: persisting snapshot: %v", err))
	}
	rf.dirty = false
}

func (rf *Raft) restore(data []byte) {
	if len(data) == 0 {
		return
	}
	var ps persistentState
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&ps); err != nil {
		panic(fmt.Sprintf("raft: decoding persisted state: %v", err))
	}
	if len(ps.Entries) == 0 {
		panic("raft: persisted log has no sentinel entry")
	}
	rf.currentTerm = ps.CurrentTerm
	rf.votedFor = ps.VotedFor
	rf.snapIndex = ps.SnapIndex
	rf.entries = ps.Entries
	rf.snapTerm = ps.Entries[0].Term
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}
