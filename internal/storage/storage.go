// Package storage defines where a Raft node keeps its durable state.
//
// Raft's safety depends on three things surviving a crash: the current term,
// the vote cast in that term, and the log. Snapshots are stored next to them.
// Implementations must make every Save* call durable before it returns.
package storage

// Storage persists a node's Raft state and its latest snapshot.
type Storage interface {
	// ReadRaftState returns the last saved Raft state, or nil if none.
	ReadRaftState() []byte
	// ReadSnapshot returns the last saved snapshot, or nil if none.
	ReadSnapshot() []byte
	// SaveRaftState durably replaces the Raft state.
	SaveRaftState(state []byte) error
	// SaveStateAndSnapshot durably replaces both. Implementations should make
	// the pair as atomic as they can; consumers tolerate a snapshot that is
	// newer than the state, but never the reverse.
	SaveStateAndSnapshot(state, snapshot []byte) error
	// RaftStateSize returns the size in bytes of the saved Raft state. The
	// replicated state machine uses it to decide when to snapshot.
	RaftStateSize() int
}

func clone(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}
