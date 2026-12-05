// Package linearize checks recorded histories of key-value operations for
// linearizability: whether the operations can be arranged in a single total
// order that (a) respects real time — an operation that finished before
// another began must come first — and (b) is a legal sequential execution of a
// key-value map.
//
// It implements the Wing & Gong search with memoisation (as popularised by the
// Porcupine and Knossos checkers). Keys are independent, so each key is checked
// separately. The search is exponential in the worst case; it is intended for
// the small, highly concurrent histories that tests generate (tens of
// operations per key).
package linearize

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// Kind is the type of an operation.
type Kind int

// Operation kinds.
const (
	Get Kind = iota
	Put
	Append
	Delete
)

func (k Kind) String() string {
	return [...]string{"get", "put", "append", "delete"}[k]
}

// Pending is the End time of an operation whose outcome is unknown (the client
// never received a reply). Such an operation may or may not have taken effect.
const Pending = int64(math.MaxInt64)

// Op is one operation in a history.
type Op struct {
	Client int
	Kind   Kind
	Key    string
	Input  string // value written by put/append
	Output string // value returned by get
	Found  bool   // whether get found the key
	Start  int64  // logical time the call was made
	End    int64  // logical time the reply arrived, or Pending
}

func (o Op) String() string {
	end := fmt.Sprint(o.End)
	if o.End == Pending {
		end = "?"
	}
	switch o.Kind {
	case Get:
		out := fmt.Sprintf("%q", o.Output)
		if !o.Found {
			out = "<missing>"
		}
		return fmt.Sprintf("[%d..%s] c%d get(%q) -> %s", o.Start, end, o.Client, o.Key, out)
	case Delete:
		return fmt.Sprintf("[%d..%s] c%d delete(%q)", o.Start, end, o.Client, o.Key)
	default:
		return fmt.Sprintf("[%d..%s] c%d %s(%q, %q)", o.Start, end, o.Client, o.Kind, o.Key, o.Input)
	}
}

// History records operations from concurrent clients using a logical clock.
type History struct {
	clock atomic.Int64
	mu    sync.Mutex
	ops   []Op
}

// Begin records the start of an operation and returns a handle for End or Fail.
func (h *History) Begin(client int, kind Kind, key, input string) int {
	start := h.clock.Add(1)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ops = append(h.ops, Op{Client: client, Kind: kind, Key: key, Input: input, Start: start, End: Pending})
	return len(h.ops) - 1
}

// End records a successful reply.
func (h *History) End(id int, output string, found bool) {
	end := h.clock.Add(1)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ops[id].End = end
	h.ops[id].Output = output
	h.ops[id].Found = found
}

// Fail leaves the operation pending: the client gave up without learning
// whether it took effect.
func (h *History) Fail(id int) {}

// Ops returns a copy of the recorded operations.
func (h *History) Ops() []Op {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]Op(nil), h.ops...)
}

// Check reports whether ops is linearizable. If it is not, the returned string
// describes the offending key and its operations.
func Check(ops []Op) (bool, string) {
	byKey := make(map[string][]Op)
	for _, op := range ops {
		if op.Kind == Get && op.End == Pending {
			continue // an unanswered read constrains nothing
		}
		byKey[op.Key] = append(byKey[op.Key], op)
	}
	keys := make([]string, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if !checkKey(byKey[k]) {
			return false, describe(k, byKey[k])
		}
	}
	return true, ""
}

func describe(key string, ops []Op) string {
	sort.Slice(ops, func(i, j int) bool { return ops[i].Start < ops[j].Start })
	var b strings.Builder
	fmt.Fprintf(&b, "history for key %q is not linearizable:\n", key)
	for _, op := range ops {
		fmt.Fprintf(&b, "  %s\n", op)
	}
	return b.String()
}

type regState struct {
	exists bool
	value  string
}

// step applies op to st. ok is false if op's recorded output contradicts st.
func step(st regState, op Op) (regState, bool) {
	switch op.Kind {
	case Get:
		if op.End == Pending {
			return st, true
		}
		if op.Found != st.exists || (st.exists && op.Output != st.value) {
			return st, false
		}
		return st, true
	case Put:
		return regState{true, op.Input}, true
	case Append:
		return regState{true, st.value + op.Input}, true
	case Delete:
		return regState{}, true
	}
	return st, false
}

func checkKey(ops []Op) bool {
	sort.Slice(ops, func(i, j int) bool { return ops[i].Start < ops[j].Start })
	n := len(ops)
	words := (n + 63) / 64
	done := make([]uint64, words)
	failed := make(map[string]struct{})

	var memoKey = func(st regState) string {
		var b strings.Builder
		for _, w := range done {
			fmt.Fprintf(&b, "%016x", w)
		}
		if st.exists {
			b.WriteByte('1')
		} else {
			b.WriteByte('0')
		}
		b.WriteString(st.value)
		return b.String()
	}

	var dfs func(remaining int, st regState) bool
	dfs = func(remaining int, st regState) bool {
		if remaining == 0 {
			return true
		}
		// Find the earliest completion among operations not yet linearised: any
		// operation that starts after it cannot go first.
		minEnd := Pending
		allPending := true
		for i := 0; i < n; i++ {
			if done[i/64]&(1<<(i%64)) != 0 {
				continue
			}
			if ops[i].End != Pending {
				allPending = false
				if ops[i].End < minEnd {
					minEnd = ops[i].End
				}
			}
		}
		if allPending {
			return true // unfinished operations can always be ordered last
		}
		key := memoKey(st)
		if _, seen := failed[key]; seen {
			return false
		}
		for i := 0; i < n; i++ {
			if done[i/64]&(1<<(i%64)) != 0 || ops[i].Start > minEnd {
				continue
			}
			next, ok := step(st, ops[i])
			if !ok {
				continue
			}
			done[i/64] |= 1 << (i % 64)
			if dfs(remaining-1, next) {
				return true
			}
			done[i/64] &^= 1 << (i % 64)
		}
		failed[key] = struct{}{}
		return false
	}
	return dfs(n, regState{})
}
