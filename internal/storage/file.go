package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
)

const (
	stateFile    = "raft-state.bin"
	snapshotFile = "snapshot.bin"
	headerSize   = 8 // crc32 (4) + payload length (4)
)

// ErrCorrupt is returned when a stored file fails its checksum.
var ErrCorrupt = errors.New("storage: corrupt file")

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// File is a crash-safe Storage backed by a directory.
//
// Each file is written to a temporary name, fsynced, and atomically renamed
// over the previous version, so a crash leaves either the old or the new
// contents but never a torn write. Every file carries a CRC-32C checksum so
// that bit rot or a manually edited file is detected on startup instead of
// being silently loaded. When state and snapshot are saved together the
// snapshot is renamed first: a crash in between leaves a snapshot that is newer
// than the Raft state, which the replicated state machine tolerates.
type File struct {
	dir string

	mu       sync.Mutex
	state    []byte
	snapshot []byte
}

// OpenFile opens (creating if necessary) a storage directory and loads any
// existing data. It fails if existing files are corrupt.
func OpenFile(dir string) (*File, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("storage: creating %s: %w", dir, err)
	}
	f := &File{dir: dir}
	var err error
	if f.state, err = readChecked(filepath.Join(dir, stateFile)); err != nil {
		return nil, err
	}
	if f.snapshot, err = readChecked(filepath.Join(dir, snapshotFile)); err != nil {
		return nil, err
	}
	return f, nil
}

// ReadRaftState implements Storage.
func (f *File) ReadRaftState() []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return clone(f.state)
}

// ReadSnapshot implements Storage.
func (f *File) ReadSnapshot() []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return clone(f.snapshot)
}

// SaveRaftState implements Storage.
func (f *File) SaveRaftState(state []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := writeChecked(filepath.Join(f.dir, stateFile), state); err != nil {
		return err
	}
	f.state = clone(state)
	return nil
}

// SaveStateAndSnapshot implements Storage.
func (f *File) SaveStateAndSnapshot(state, snapshot []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := writeChecked(filepath.Join(f.dir, snapshotFile), snapshot); err != nil {
		return err
	}
	f.snapshot = clone(snapshot)
	if err := writeChecked(filepath.Join(f.dir, stateFile), state); err != nil {
		return err
	}
	f.state = clone(state)
	return nil
}

// RaftStateSize implements Storage.
func (f *File) RaftStateSize() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.state)
}

func writeChecked(path string, payload []byte) (err error) {
	tmp := path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("storage: %w", err)
	}
	defer func() {
		if err != nil {
			file.Close()
			os.Remove(tmp)
		}
	}()

	var hdr [headerSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], crc32.Checksum(payload, crcTable))
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(payload)))
	if _, err = file.Write(hdr[:]); err != nil {
		return fmt.Errorf("storage: %w", err)
	}
	if _, err = file.Write(payload); err != nil {
		return fmt.Errorf("storage: %w", err)
	}
	if err = file.Sync(); err != nil {
		return fmt.Errorf("storage: fsync: %w", err)
	}
	if err = file.Close(); err != nil {
		return fmt.Errorf("storage: %w", err)
	}
	if err = os.Rename(tmp, path); err != nil {
		return fmt.Errorf("storage: rename: %w", err)
	}
	syncDir(filepath.Dir(path))
	return nil
}

func readChecked(path string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("storage: %w", err)
	}
	if len(data) < headerSize {
		return nil, fmt.Errorf("%w: %s is truncated", ErrCorrupt, path)
	}
	sum := binary.LittleEndian.Uint32(data[0:4])
	n := binary.LittleEndian.Uint32(data[4:8])
	payload := data[headerSize:]
	if uint32(len(payload)) != n {
		return nil, fmt.Errorf("%w: %s has length %d, header says %d", ErrCorrupt, path, len(payload), n)
	}
	if crc32.Checksum(payload, crcTable) != sum {
		return nil, fmt.Errorf("%w: %s fails its checksum", ErrCorrupt, path)
	}
	if len(payload) == 0 {
		return nil, nil
	}
	return payload, nil
}

// syncDir fsyncs a directory so a rename survives power loss. It is best
// effort: some platforms (Windows) cannot open directories for syncing.
func syncDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
}
