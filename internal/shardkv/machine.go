package shardkv

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/your-username/raftkv/internal/kv"
	"github.com/your-username/raftkv/internal/rsm"
	"github.com/your-username/raftkv/internal/shardctrler"
)

type opKind string

const (
	opClient  opKind = "client"
	opConfig  opKind = "config"
	opInsert  opKind = "insert"
	opDelete  opKind = "delete"
	opConfirm opKind = "confirm"
)

// op is a command in the group's Raft log. Which fields are used depends on Kind.
type op struct {
	Kind opKind

	Client CommandArgs // opClient

	Config shardctrler.Config // opConfig

	ConfigNum int               // opInsert, opDelete, opConfirm
	ShardIDs  []int             // opDelete, opConfirm
	Shards    map[int]ShardData // opInsert
}

type result struct {
	Err   Err
	Value string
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
	if len(b) > 0 {
		if err := json.Unmarshal(b, &r); err != nil {
			panic(fmt.Sprintf("shardkv: undecodable result: %v", err))
		}
	}
	return r
}

// shard is the replicated state of one shard.
type shard struct {
	State    ShardState
	Data     map[string]string
	Sessions rsm.Sessions
}

func (sh *shard) reset(state ShardState) {
	sh.State = state
	sh.Data = make(map[string]string)
	sh.Sessions = rsm.Sessions{}
}

// machine is the deterministic state machine of a replica group. All mutation
// happens in Apply (driven by the Raft log); the mutex exists only so that
// RPC handlers and background loops can read a consistent view.
type machine struct {
	gid int

	mu     sync.Mutex
	cfg    shardctrler.Config // current configuration
	prev   shardctrler.Config // the one before it (to find previous owners)
	shards [NShards]*shard
}

func newMachine(gid int) *machine {
	m := &machine{gid: gid, cfg: shardctrler.Config{Groups: map[int][]string{}}, prev: shardctrler.Config{Groups: map[int][]string{}}}
	for i := range m.shards {
		m.shards[i] = &shard{}
		m.shards[i].reset(Invalid)
	}
	return m
}

// Apply implements rsm.StateMachine.
func (m *machine) Apply(command []byte) []byte {
	var o op
	if err := json.Unmarshal(command, &o); err != nil {
		panic(fmt.Sprintf("shardkv: undecodable committed command: %v", err))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	switch o.Kind {
	case opClient:
		return m.applyClient(&o.Client)
	case opConfig:
		m.applyConfig(o.Config)
	case opInsert:
		m.applyInsert(&o)
	case opDelete:
		m.applyDelete(&o)
	case opConfirm:
		m.applyConfirm(&o)
	default:
		panic(fmt.Sprintf("shardkv: unknown command kind %q", o.Kind))
	}
	return nil
}

// canServeLocked reports whether this group may serve keys of shard id now.
// A shard in GCing state has its data installed and is fully servable: the
// previous owner stopped serving it when it moved to BePulled.
func (m *machine) canServeLocked(id int) bool {
	sh := m.shards[id]
	return m.cfg.Shards[id] == m.gid && (sh.State == Serving || sh.State == GCing)
}

func (m *machine) applyClient(a *CommandArgs) []byte {
	id := Key2Shard(a.Key)
	// Ownership is re-checked at apply time: the shard may have moved between
	// the moment the request was proposed and the moment it was committed.
	if !m.canServeLocked(id) {
		return encodeResult(result{Err: ErrWrongGroup})
	}
	sh := m.shards[id]
	if a.ClientID != 0 {
		if res, dup := sh.Sessions.Check(a.ClientID, a.Seq); dup {
			return res
		}
	}
	var r result
	switch a.Op {
	case kv.OpGet:
		v, ok := sh.Data[a.Key]
		if !ok {
			r.Err = ErrNoKey
		}
		r.Value = v
	case kv.OpPut:
		sh.Data[a.Key] = a.Value
	case kv.OpAppend:
		sh.Data[a.Key] += a.Value
	case kv.OpDelete:
		delete(sh.Data, a.Key)
	default:
		r.Err = ErrBadRequest
	}
	res := encodeResult(r)
	if a.ClientID != 0 {
		sh.Sessions.Record(a.ClientID, a.Seq, res)
	}
	return res
}

// stableLocked reports whether no shard is mid-migration.
func (m *machine) stableLocked() bool {
	for _, sh := range m.shards {
		if sh.State != Invalid && sh.State != Serving {
			return false
		}
	}
	return true
}

func (m *machine) applyConfig(next shardctrler.Config) {
	if next.Num != m.cfg.Num+1 || !m.stableLocked() {
		return // stale, duplicate, or we are still finishing the last migration
	}
	m.prev = m.cfg
	m.cfg = next.Clone()
	for i, sh := range m.shards {
		wasMine := m.prev.Shards[i] == m.gid
		isMine := m.cfg.Shards[i] == m.gid
		switch {
		case !wasMine && isMine:
			if m.prev.Shards[i] == 0 {
				sh.reset(Serving) // never owned by anyone: starts empty
			} else {
				sh.State = Pulling
			}
		case wasMine && !isMine:
			if m.cfg.Shards[i] == 0 {
				sh.reset(Invalid) // nobody to hand it to
			} else {
				sh.State = BePulled
			}
		}
	}
}

func (m *machine) applyInsert(o *op) {
	if o.ConfigNum != m.cfg.Num {
		return
	}
	for id, data := range o.Shards {
		sh := m.shards[id]
		if sh.State != Pulling {
			continue // already installed by an earlier (duplicate) command
		}
		sh.Data = data.Data
		if sh.Data == nil {
			sh.Data = make(map[string]string)
		}
		sh.Sessions = data.Sessions
		sh.State = GCing
	}
}

func (m *machine) applyDelete(o *op) {
	if o.ConfigNum != m.cfg.Num {
		return
	}
	for _, id := range o.ShardIDs {
		if sh := m.shards[id]; sh.State == BePulled {
			sh.reset(Invalid)
		}
	}
}

func (m *machine) applyConfirm(o *op) {
	if o.ConfigNum != m.cfg.Num {
		return
	}
	for _, id := range o.ShardIDs {
		if sh := m.shards[id]; sh.State == GCing {
			sh.State = Serving
		}
	}
}

type machineSnapshot struct {
	Cfg    shardctrler.Config
	Prev   shardctrler.Config
	Shards [NShards]shard
}

// Snapshot implements rsm.StateMachine.
func (m *machine) Snapshot() []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	snap := machineSnapshot{Cfg: m.cfg, Prev: m.prev}
	for i, sh := range m.shards {
		snap.Shards[i] = *sh
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(&snap); err != nil {
		panic(fmt.Sprintf("shardkv: encoding snapshot: %v", err))
	}
	return buf.Bytes()
}

// Restore implements rsm.StateMachine.
func (m *machine) Restore(data []byte) {
	var snap machineSnapshot
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&snap); err != nil {
		panic(fmt.Sprintf("shardkv: decoding snapshot: %v", err))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cfg, m.prev = snap.Cfg, snap.Prev
	if m.cfg.Groups == nil {
		m.cfg.Groups = map[int][]string{}
	}
	if m.prev.Groups == nil {
		m.prev.Groups = map[int][]string{}
	}
	for i := range m.shards {
		sh := snap.Shards[i]
		if sh.Data == nil {
			sh.Data = make(map[string]string)
		}
		m.shards[i] = &sh
	}
}

// --- read-only views used by handlers and loops -------------------------------

// view is a consistent copy of the migration-relevant state.
type view struct {
	cfg, prev shardctrler.Config
	states    [NShards]ShardState
}

func (m *machine) view() view {
	m.mu.Lock()
	defer m.mu.Unlock()
	v := view{cfg: m.cfg.Clone(), prev: m.prev.Clone()}
	for i, sh := range m.shards {
		v.states[i] = sh.State
	}
	return v
}

// groupByPreviousOwner groups the shards in the given state by the group that
// owned them in the previous configuration.
func (v view) groupByPreviousOwner(state ShardState) map[int][]int {
	out := make(map[int][]int)
	for i, st := range v.states {
		if st == state {
			gid := v.prev.Shards[i]
			out[gid] = append(out[gid], i)
		}
	}
	return out
}

// stable reports whether no shard is mid-migration.
func (m *machine) stable() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stableLocked()
}

// configNum returns the current configuration number.
func (m *machine) configNum() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.cfg.Num
}

// canServe reports whether the group may serve shard id right now.
func (m *machine) canServe(id int) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.canServeLocked(id)
}

// extractShards returns deep copies of the requested BePulled shards, or an
// error code if this group has not reached the requested configuration yet.
func (m *machine) extractShards(configNum int, ids []int) (map[int]ShardData, Err) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if configNum > m.cfg.Num {
		return nil, ErrNotReady // we have not caught up with the requester
	}
	if configNum < m.cfg.Num {
		return map[int]ShardData{}, OK // long since handed over and deleted
	}
	out := make(map[int]ShardData, len(ids))
	for _, id := range ids {
		if id < 0 || id >= NShards {
			return nil, ErrBadRequest
		}
		sh := m.shards[id]
		if sh.State != BePulled {
			continue // already deleted: the requester has it
		}
		data := make(map[string]string, len(sh.Data))
		for k, v := range sh.Data {
			data[k] = v
		}
		out[id] = ShardData{Data: data, Sessions: sh.Sessions.Clone()}
	}
	return out, OK
}

// ShardStates returns the state of every shard (for status/tests).
func (m *machine) shardStates() [NShards]ShardState {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out [NShards]ShardState
	for i, sh := range m.shards {
		out[i] = sh.State
	}
	return out
}

// keyCount returns the number of keys stored in shards this group serves.
func (m *machine) keyCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, sh := range m.shards {
		n += len(sh.Data)
	}
	return n
}
