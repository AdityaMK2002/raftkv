package linearize

import "testing"

func op(client int, kind Kind, key, in, out string, found bool, start, end int64) Op {
	return Op{Client: client, Kind: kind, Key: key, Input: in, Output: out, Found: found, Start: start, End: end}
}

func TestSequentialHistoryIsLinearizable(t *testing.T) {
	ops := []Op{
		op(1, Put, "x", "a", "", false, 1, 2),
		op(1, Get, "x", "", "a", true, 3, 4),
		op(1, Append, "x", "b", "", false, 5, 6),
		op(1, Get, "x", "", "ab", true, 7, 8),
		op(1, Delete, "x", "", "", false, 9, 10),
		op(1, Get, "x", "", "", false, 11, 12),
	}
	if ok, msg := Check(ops); !ok {
		t.Fatalf("expected linearizable:\n%s", msg)
	}
}

func TestStaleReadIsRejected(t *testing.T) {
	ops := []Op{
		op(1, Put, "x", "new", "", false, 1, 2),
		// Starts after the put finished, yet sees no value.
		op(2, Get, "x", "", "", false, 3, 4),
	}
	if ok, _ := Check(ops); ok {
		t.Fatal("a stale read must not be linearizable")
	}
}

func TestConcurrentOperationsMayOrderEitherWay(t *testing.T) {
	// The get overlaps the put, so it may see either the old or the new value.
	for _, seen := range []struct {
		out   string
		found bool
	}{{"", false}, {"v", true}} {
		ops := []Op{
			op(1, Put, "x", "v", "", false, 1, 4),
			op(2, Get, "x", "", seen.out, seen.found, 2, 3),
		}
		if ok, msg := Check(ops); !ok {
			t.Fatalf("get returning %v should be allowed:\n%s", seen, msg)
		}
	}
}

func TestLostAppendIsRejected(t *testing.T) {
	ops := []Op{
		op(1, Append, "x", "a", "", false, 1, 2),
		op(2, Append, "x", "b", "", false, 3, 4),
		op(3, Get, "x", "", "b", true, 5, 6), // the first append vanished
	}
	if ok, _ := Check(ops); ok {
		t.Fatal("a lost append must not be linearizable")
	}
}

func TestDuplicatedAppendIsRejected(t *testing.T) {
	ops := []Op{
		op(1, Append, "x", "a", "", false, 1, 2),
		op(2, Get, "x", "", "aa", true, 3, 4), // applied twice
	}
	if ok, _ := Check(ops); ok {
		t.Fatal("a duplicated append must not be linearizable")
	}
}

func TestPendingWriteMayTakeEffect(t *testing.T) {
	ops := []Op{
		op(1, Put, "x", "maybe", "", false, 1, Pending), // client never heard back
		op(2, Get, "x", "", "maybe", true, 5, 6),
	}
	if ok, msg := Check(ops); !ok {
		t.Fatalf("a pending write may have taken effect:\n%s", msg)
	}
	// ...or not.
	ops[1] = op(2, Get, "x", "", "", false, 5, 6)
	if ok, msg := Check(ops); !ok {
		t.Fatalf("a pending write may also have been lost:\n%s", msg)
	}
}

func TestReadsCannotGoBackInTime(t *testing.T) {
	ops := []Op{
		op(1, Put, "x", "1", "", false, 1, 10),
		op(2, Get, "x", "", "1", true, 2, 3),
		op(3, Get, "x", "", "", false, 4, 5), // starts after a read already saw "1"
	}
	if ok, _ := Check(ops); ok {
		t.Fatal("reads must not observe a value and then its absence")
	}
}

func TestKeysAreIndependent(t *testing.T) {
	ops := []Op{
		op(1, Put, "a", "1", "", false, 1, 2),
		op(2, Put, "b", "2", "", false, 1, 2),
		op(1, Get, "a", "", "1", true, 3, 4),
		op(2, Get, "b", "", "2", true, 3, 4),
	}
	if ok, msg := Check(ops); !ok {
		t.Fatalf("expected linearizable:\n%s", msg)
	}
}

func TestHistoryRecorder(t *testing.T) {
	var h History
	id := h.Begin(1, Put, "k", "v")
	h.End(id, "", false)
	id = h.Begin(1, Get, "k", "")
	h.End(id, "v", true)
	lost := h.Begin(2, Put, "k", "w")
	h.Fail(lost)
	ops := h.Ops()
	if len(ops) != 3 || ops[2].End != Pending {
		t.Fatalf("unexpected history %+v", ops)
	}
	if ok, msg := Check(ops); !ok {
		t.Fatal(msg)
	}
}
