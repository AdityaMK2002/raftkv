package shardctrler

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"fmt"

	"github.com/your-username/raftkv/internal/rsm"
)

// result is the outcome of applying one controller command.
type result struct {
	Err    Err
	Config Config
}

// State is the deterministic state machine of the controller: the full history
// of configurations plus the client session table. It implements
// rsm.StateMachine.
type State struct {
	configs  []Config
	sessions rsm.Sessions
}

// NewState returns a controller holding only the empty configuration 0.
func NewState() *State {
	return &State{configs: []Config{{Groups: map[int][]string{}}}}
}

func (s *State) latest() Config { return s.configs[len(s.configs)-1] }

// Apply implements rsm.StateMachine.
func (s *State) Apply(command []byte) []byte {
	var op CommandArgs
	if err := json.Unmarshal(command, &op); err != nil {
		panic(fmt.Sprintf("shardctrler: undecodable committed command: %v", err))
	}
	if op.ClientID != 0 {
		if res, dup := s.sessions.Check(op.ClientID, op.Seq); dup {
			return res
		}
	}
	out, err := json.Marshal(s.execute(&op))
	if err != nil {
		panic(err)
	}
	if op.ClientID != 0 {
		s.sessions.Record(op.ClientID, op.Seq, out)
	}
	return out
}

func (s *State) execute(op *CommandArgs) result {
	switch op.Op {
	case OpQuery:
		if op.Num < 0 || op.Num >= len(s.configs) {
			return result{Config: s.latest().Clone()}
		}
		return result{Config: s.configs[op.Num].Clone()}

	case OpJoin:
		if len(op.Servers) == 0 {
			return result{Err: ErrBadRequest}
		}
		next := s.latest().Clone()
		for gid, servers := range op.Servers {
			if gid <= 0 || len(servers) == 0 {
				return result{Err: ErrBadRequest}
			}
			next.Groups[gid] = append([]string(nil), servers...)
		}
		next.Num++
		next.Shards = Rebalance(next.Shards, next.Groups)
		s.configs = append(s.configs, next)

	case OpLeave:
		next := s.latest().Clone()
		for _, gid := range op.GIDs {
			delete(next.Groups, gid)
		}
		next.Num++
		next.Shards = Rebalance(next.Shards, next.Groups)
		s.configs = append(s.configs, next)

	case OpMove:
		next := s.latest().Clone()
		if _, ok := next.Groups[op.GID]; !ok || op.Shard < 0 || op.Shard >= NShards {
			return result{Err: ErrBadRequest}
		}
		next.Num++
		next.Shards[op.Shard] = op.GID
		s.configs = append(s.configs, next)

	default:
		return result{Err: ErrBadRequest}
	}
	return result{}
}

type stateSnapshot struct {
	Configs  []Config
	Sessions rsm.Sessions
}

// Snapshot implements rsm.StateMachine.
func (s *State) Snapshot() []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(stateSnapshot{Configs: s.configs, Sessions: s.sessions}); err != nil {
		panic(fmt.Sprintf("shardctrler: encoding snapshot: %v", err))
	}
	return buf.Bytes()
}

// Restore implements rsm.StateMachine.
func (s *State) Restore(snapshot []byte) {
	var snap stateSnapshot
	if err := gob.NewDecoder(bytes.NewReader(snapshot)).Decode(&snap); err != nil {
		panic(fmt.Sprintf("shardctrler: decoding snapshot: %v", err))
	}
	for i := range snap.Configs {
		if snap.Configs[i].Groups == nil {
			snap.Configs[i].Groups = map[int][]string{}
		}
	}
	s.configs = snap.Configs
	s.sessions = snap.Sessions
}
