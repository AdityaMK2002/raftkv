package storage

import "sync"

// Memory is a Storage that keeps everything in RAM. It survives the crash of
// a simulated node as long as the test keeps the value (or a Clone of it).
type Memory struct {
	mu       sync.Mutex
	state    []byte
	snapshot []byte
}

// NewMemory returns an empty in-memory store.
func NewMemory() *Memory { return &Memory{} }

// Clone returns an independent copy. Tests restart a "crashed" node on a
// clone so that goroutines left over from the old incarnation cannot write to
// the new incarnation's storage.
func (m *Memory) Clone() *Memory {
	m.mu.Lock()
	defer m.mu.Unlock()
	return &Memory{state: clone(m.state), snapshot: clone(m.snapshot)}
}

// ReadRaftState implements Storage.
func (m *Memory) ReadRaftState() []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	return clone(m.state)
}

// ReadSnapshot implements Storage.
func (m *Memory) ReadSnapshot() []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	return clone(m.snapshot)
}

// SaveRaftState implements Storage.
func (m *Memory) SaveRaftState(state []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = clone(state)
	return nil
}

// SaveStateAndSnapshot implements Storage.
func (m *Memory) SaveStateAndSnapshot(state, snapshot []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state = clone(state)
	m.snapshot = clone(snapshot)
	return nil
}

// RaftStateSize implements Storage.
func (m *Memory) RaftStateSize() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.state)
}

// SnapshotSize returns the size of the saved snapshot (test helper).
func (m *Memory) SnapshotSize() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.snapshot)
}
