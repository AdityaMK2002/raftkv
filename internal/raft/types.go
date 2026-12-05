package raft

import (
	"io"
	"log/slog"
	"time"
)

// Role is the state a node is currently in.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "unknown"
	}
}

// LogEntry is one slot of the replicated log. An entry with an empty Command is
// a no-op: a freshly elected leader appends one so it can commit entries from
// earlier terms (Raft paper, section 8).
type LogEntry struct {
	Term    int
	Command []byte
}

// ApplyMsg is delivered, in log order, on the apply channel. Exactly one of
// CommandValid and SnapshotValid is true.
type ApplyMsg struct {
	CommandValid bool
	Command      []byte // empty for leader no-ops; consumers should skip them
	CommandIndex int
	CommandTerm  int

	SnapshotValid bool
	Snapshot      []byte
	SnapshotIndex int
	SnapshotTerm  int
}

// RequestVoteArgs is used for both real elections and pre-votes. A pre-vote
// asks "would you vote for me if I started an election in Term?" and changes
// no state on the receiver.
type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
	PreVote      bool
}

// RequestVoteReply answers a RequestVote RPC.
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// AppendEntriesArgs replicates log entries and doubles as the heartbeat.
type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

// AppendEntriesReply answers an AppendEntries RPC. On failure it carries
// enough information for the leader to skip back over a whole conflicting term
// instead of probing one index at a time.
type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictIndex int // first index the follower wants to be (re)sent
	ConflictTerm  int // term of the conflicting entry, or -1 if the log was too short
}

// InstallSnapshotArgs sends a complete snapshot to a follower that has fallen
// behind the leader's compacted log.
type InstallSnapshotArgs struct {
	Term              int
	LeaderID          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

// InstallSnapshotReply answers an InstallSnapshot RPC.
type InstallSnapshotReply struct {
	Term int
}

// Status is a point-in-time view of a node, for observability.
type Status struct {
	ID            int    `json:"id"`
	Term          int    `json:"term"`
	Role          string `json:"role"`
	LeaderID      int    `json:"leader_id"`
	CommitIndex   int    `json:"commit_index"`
	LastApplied   int    `json:"last_applied"`
	LastLogIndex  int    `json:"last_log_index"`
	SnapshotIndex int    `json:"snapshot_index"`
	LogLength     int    `json:"log_length"`
}

// Config tunes timing and behaviour. The zero value is usable: every field
// falls back to a sensible default.
type Config struct {
	// ElectionTimeoutMin/Max bound the randomised time a follower waits without
	// hearing from a leader before it starts a campaign. Default 200ms-400ms.
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	// HeartbeatInterval is how often an idle leader contacts followers. It must
	// be well below ElectionTimeoutMin. Default 50ms.
	HeartbeatInterval time.Duration
	// MaxEntriesPerAppend caps the entries sent in one AppendEntries. Default 256.
	MaxEntriesPerAppend int
	// DisablePreVote turns off the pre-vote phase (Raft thesis, section 9.6).
	// With pre-vote, a node that was partitioned away cannot disrupt a healthy
	// cluster by returning with an inflated term.
	DisablePreVote bool
	// Logger receives debug events. Defaults to discarding everything.
	Logger *slog.Logger
}

func (c Config) withDefaults() Config {
	if c.ElectionTimeoutMin <= 0 {
		c.ElectionTimeoutMin = 200 * time.Millisecond
	}
	if c.ElectionTimeoutMax <= c.ElectionTimeoutMin {
		c.ElectionTimeoutMax = c.ElectionTimeoutMin * 2
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 50 * time.Millisecond
	}
	if c.MaxEntriesPerAppend <= 0 {
		c.MaxEntriesPerAppend = 256
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return c
}

// RPC method names registered by (*Raft).RegisterRPC.
const (
	MethodRequestVote     = "Raft.RequestVote"
	MethodAppendEntries   = "Raft.AppendEntries"
	MethodInstallSnapshot = "Raft.InstallSnapshot"
)
