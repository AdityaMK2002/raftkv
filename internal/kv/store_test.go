package kv

import (
	"encoding/json"
	"testing"
)

func apply(t *testing.T, s *Store, args CommandArgs) result {
	t.Helper()
	b, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	return decodeResult(s.Apply(b))
}

func TestStoreBasicSemantics(t *testing.T) {
	s := NewStore()
	if r := apply(t, s, CommandArgs{Op: OpGet, Key: "k"}); r.Err != ErrNoKey {
		t.Fatalf("get of missing key: %+v", r)
	}
	apply(t, s, CommandArgs{Op: OpPut, Key: "k", Value: "a"})
	apply(t, s, CommandArgs{Op: OpAppend, Key: "k", Value: "b"})
	if r := apply(t, s, CommandArgs{Op: OpGet, Key: "k"}); r.Err != OK || r.Value != "ab" {
		t.Fatalf("expected ab, got %+v", r)
	}
	apply(t, s, CommandArgs{Op: OpAppend, Key: "fresh", Value: "x"})
	if r := apply(t, s, CommandArgs{Op: OpGet, Key: "fresh"}); r.Value != "x" {
		t.Fatalf("append to a missing key should create it, got %+v", r)
	}
	apply(t, s, CommandArgs{Op: OpDelete, Key: "k"})
	if r := apply(t, s, CommandArgs{Op: OpGet, Key: "k"}); r.Err != ErrNoKey {
		t.Fatalf("key should be gone: %+v", r)
	}
	if r := apply(t, s, CommandArgs{Op: OpDelete, Key: "never-existed"}); r.Err != OK {
		t.Fatalf("deleting a missing key must succeed: %+v", r)
	}
}

func TestStoreDeduplicatesRetries(t *testing.T) {
	s := NewStore()
	req := CommandArgs{ClientID: 7, Seq: 1, Op: OpAppend, Key: "k", Value: "x"}
	for i := 0; i < 3; i++ {
		apply(t, s, req) // the same request delivered three times
	}
	if r := apply(t, s, CommandArgs{Op: OpGet, Key: "k"}); r.Value != "x" {
		t.Fatalf("append applied more than once: %q", r.Value)
	}

	// A new sequence number from the same client is a new request.
	apply(t, s, CommandArgs{ClientID: 7, Seq: 2, Op: OpAppend, Key: "k", Value: "y"})
	// An old, delayed duplicate arriving after that must be ignored.
	apply(t, s, req)
	if r := apply(t, s, CommandArgs{Op: OpGet, Key: "k"}); r.Value != "xy" {
		t.Fatalf("expected xy, got %q", r.Value)
	}

	// Another client with the same sequence number is unaffected.
	apply(t, s, CommandArgs{ClientID: 8, Seq: 1, Op: OpAppend, Key: "k", Value: "z"})
	if r := apply(t, s, CommandArgs{Op: OpGet, Key: "k"}); r.Value != "xyz" {
		t.Fatalf("expected xyz, got %q", r.Value)
	}
}

func TestStoreReplaysCachedGetResult(t *testing.T) {
	s := NewStore()
	apply(t, s, CommandArgs{Op: OpPut, Key: "k", Value: "old"})
	get := CommandArgs{ClientID: 1, Seq: 1, Op: OpGet, Key: "k"}
	first := apply(t, s, get)
	apply(t, s, CommandArgs{Op: OpPut, Key: "k", Value: "new"})
	// Replaying the retried Get must return what the original returned, not the
	// current value, or the client would see time go backwards.
	if again := apply(t, s, get); again != first {
		t.Fatalf("replayed get returned %+v, original %+v", again, first)
	}
}

func TestStoreSnapshotRoundTrip(t *testing.T) {
	s := NewStore()
	apply(t, s, CommandArgs{ClientID: 3, Seq: 1, Op: OpPut, Key: "a", Value: "1"})
	apply(t, s, CommandArgs{ClientID: 3, Seq: 2, Op: OpAppend, Key: "a", Value: "2"})

	restored := NewStore()
	restored.Restore(s.Snapshot())
	if r := apply(t, restored, CommandArgs{Op: OpGet, Key: "a"}); r.Value != "12" {
		t.Fatalf("restored value %q", r.Value)
	}
	// The session table must survive too, or a retry after restore would be
	// applied a second time.
	apply(t, restored, CommandArgs{ClientID: 3, Seq: 2, Op: OpAppend, Key: "a", Value: "2"})
	if r := apply(t, restored, CommandArgs{Op: OpGet, Key: "a"}); r.Value != "12" {
		t.Fatalf("duplicate applied after restore: %q", r.Value)
	}
}

func TestStoreRestoreFromEmptySnapshot(t *testing.T) {
	s := NewStore()
	restored := NewStore()
	restored.Restore(s.Snapshot())
	apply(t, restored, CommandArgs{Op: OpPut, Key: "k", Value: "v"}) // must not panic on nil maps
	if r := apply(t, restored, CommandArgs{Op: OpGet, Key: "k"}); r.Value != "v" {
		t.Fatalf("got %+v", r)
	}
}

func TestRequestValidation(t *testing.T) {
	for _, a := range []CommandArgs{
		{Op: OpGet},
		{Op: "bogus", Key: "k"},
		{Op: OpPut},
	} {
		if a.Valid() {
			t.Errorf("%+v should be invalid", a)
		}
	}
	if a := (CommandArgs{Op: OpPut, Key: "k"}); !a.Valid() {
		t.Error("put with empty value should be valid")
	}
}
