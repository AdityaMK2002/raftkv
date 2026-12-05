package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestMemoryRoundTripAndIsolation(t *testing.T) {
	m := NewMemory()
	if m.ReadRaftState() != nil || m.ReadSnapshot() != nil || m.RaftStateSize() != 0 {
		t.Fatal("a fresh store must be empty")
	}
	state := []byte("state-1")
	if err := m.SaveRaftState(state); err != nil {
		t.Fatal(err)
	}
	state[0] = 'X' // mutating the caller's slice must not affect the store
	if got := m.ReadRaftState(); string(got) != "state-1" {
		t.Fatalf("store aliased the caller's buffer: %q", got)
	}
	got := m.ReadRaftState()
	got[0] = 'Y' // nor must mutating what was read
	if again := m.ReadRaftState(); string(again) != "state-1" {
		t.Fatalf("store handed out its internal buffer: %q", again)
	}
	if m.RaftStateSize() != 7 {
		t.Fatalf("size %d", m.RaftStateSize())
	}
	if err := m.SaveStateAndSnapshot([]byte("s2"), []byte("snap")); err != nil {
		t.Fatal(err)
	}
	if string(m.ReadRaftState()) != "s2" || string(m.ReadSnapshot()) != "snap" || m.SnapshotSize() != 4 {
		t.Fatal("SaveStateAndSnapshot did not store both")
	}
}

func TestMemoryCloneIsIndependent(t *testing.T) {
	m := NewMemory()
	_ = m.SaveStateAndSnapshot([]byte("a"), []byte("b"))
	c := m.Clone()
	_ = m.SaveStateAndSnapshot([]byte("changed"), []byte("changed"))
	if string(c.ReadRaftState()) != "a" || string(c.ReadSnapshot()) != "b" {
		t.Fatal("clone shares state with the original")
	}
}

func TestFileRoundTripAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	f, err := OpenFile(dir)
	if err != nil {
		t.Fatal(err)
	}
	if f.ReadRaftState() != nil || f.ReadSnapshot() != nil {
		t.Fatal("new directory should be empty")
	}
	if err := f.SaveRaftState([]byte("raft-state")); err != nil {
		t.Fatal(err)
	}
	if err := f.SaveStateAndSnapshot([]byte("raft-state-2"), bytes.Repeat([]byte("S"), 100000)); err != nil {
		t.Fatal(err)
	}

	g, err := OpenFile(dir)
	if err != nil {
		t.Fatal(err)
	}
	if string(g.ReadRaftState()) != "raft-state-2" || len(g.ReadSnapshot()) != 100000 || g.RaftStateSize() != 12 {
		t.Fatalf("reopened store lost data: state=%q snapshot=%d bytes", g.ReadRaftState(), len(g.ReadSnapshot()))
	}
}

func TestFileLeavesNoTempFiles(t *testing.T) {
	dir := t.TempDir()
	f, _ := OpenFile(dir)
	for i := 0; i < 5; i++ {
		if err := f.SaveStateAndSnapshot([]byte{byte(i)}, []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".tmp" {
			t.Fatalf("temp file %s left behind", e.Name())
		}
	}
	if len(entries) != 2 {
		t.Fatalf("expected exactly state and snapshot files, found %d entries", len(entries))
	}
}

func TestFileDetectsCorruption(t *testing.T) {
	cases := map[string]func(path string){
		"flipped payload byte": func(p string) {
			b, _ := os.ReadFile(p)
			b[len(b)-1] ^= 0xFF
			_ = os.WriteFile(p, b, 0o644)
		},
		"truncated payload": func(p string) {
			b, _ := os.ReadFile(p)
			_ = os.WriteFile(p, b[:len(b)-3], 0o644)
		},
		"truncated header": func(p string) {
			_ = os.WriteFile(p, []byte{1, 2, 3}, 0o644)
		},
	}
	for name, corrupt := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			f, _ := OpenFile(dir)
			if err := f.SaveRaftState([]byte("precious raft state")); err != nil {
				t.Fatal(err)
			}
			corrupt(filepath.Join(dir, stateFile))
			if _, err := OpenFile(dir); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("expected ErrCorrupt, got %v", err)
			}
		})
	}
}

func TestFileIgnoresStrayTempFile(t *testing.T) {
	// A crash mid-write leaves "<name>.tmp" behind. It must never be loaded.
	dir := t.TempDir()
	f, _ := OpenFile(dir)
	_ = f.SaveRaftState([]byte("good"))
	_ = os.WriteFile(filepath.Join(dir, stateFile+".tmp"), []byte("half-written garbage"), 0o644)
	g, err := OpenFile(dir)
	if err != nil {
		t.Fatal(err)
	}
	if string(g.ReadRaftState()) != "good" {
		t.Fatalf("loaded %q", g.ReadRaftState())
	}
}

func TestFileEmptyPayloadRoundTrips(t *testing.T) {
	dir := t.TempDir()
	f, _ := OpenFile(dir)
	if err := f.SaveRaftState(nil); err != nil {
		t.Fatal(err)
	}
	g, err := OpenFile(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(g.ReadRaftState()) != 0 {
		t.Fatal("expected empty state")
	}
}
