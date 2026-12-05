package kv

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"fmt"

	"github.com/your-username/raftkv/internal/rsm"
)

// result is the outcome of applying one command.
type result struct {
	Err   Err
	Value string
}

// Store is the deterministic state machine behind a kv.Server: a map plus the
// client session table used for deduplication. It implements rsm.StateMachine
// and is only ever touched from the RSM's apply goroutine.
type Store struct {
	data     map[string]string
	sessions rsm.Sessions
}

// NewStore returns an empty store.
func NewStore() *Store {
	return &Store{data: make(map[string]string)}
}

// Apply implements rsm.StateMachine.
func (s *Store) Apply(command []byte) []byte {
	var op CommandArgs
	if err := json.Unmarshal(command, &op); err != nil {
		panic(fmt.Sprintf("kv: undecodable committed command: %v", err))
	}
	if op.ClientID != 0 {
		if res, dup := s.sessions.Check(op.ClientID, op.Seq); dup {
			return res
		}
	}
	res := encodeResult(s.execute(&op))
	if op.ClientID != 0 {
		s.sessions.Record(op.ClientID, op.Seq, res)
	}
	return res
}

func (s *Store) execute(op *CommandArgs) result {
	switch op.Op {
	case OpGet:
		v, ok := s.data[op.Key]
		if !ok {
			return result{Err: ErrNoKey}
		}
		return result{Value: v}
	case OpPut:
		s.data[op.Key] = op.Value
	case OpAppend:
		s.data[op.Key] += op.Value
	case OpDelete:
		delete(s.data, op.Key)
	default:
		return result{Err: ErrBadRequest}
	}
	return result{}
}

type storeSnapshot struct {
	Data     map[string]string
	Sessions rsm.Sessions
}

// Snapshot implements rsm.StateMachine.
func (s *Store) Snapshot() []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(storeSnapshot{Data: s.data, Sessions: s.sessions}); err != nil {
		panic(fmt.Sprintf("kv: encoding snapshot: %v", err))
	}
	return buf.Bytes()
}

// Restore implements rsm.StateMachine.
func (s *Store) Restore(snapshot []byte) {
	var snap storeSnapshot
	if err := gob.NewDecoder(bytes.NewReader(snapshot)).Decode(&snap); err != nil {
		panic(fmt.Sprintf("kv: decoding snapshot: %v", err))
	}
	if snap.Data == nil {
		snap.Data = make(map[string]string)
	}
	s.data = snap.Data
	s.sessions = snap.Sessions
}

func encodeResult(r result) []byte {
	b, err := json.Marshal(r)
	if err != nil {
		panic(err)
	}
	return b
}

func decodeResult(b []byte) result {
	var r result
	if len(b) == 0 {
		return r
	}
	if err := json.Unmarshal(b, &r); err != nil {
		panic(fmt.Sprintf("kv: undecodable result: %v", err))
	}
	return r
}
