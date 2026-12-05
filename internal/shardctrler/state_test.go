package shardctrler

import (
	"encoding/json"
	"testing"
)

func run(t *testing.T, s *State, args CommandArgs) result {
	t.Helper()
	b, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	var r result
	if err := json.Unmarshal(s.Apply(b), &r); err != nil {
		t.Fatal(err)
	}
	return r
}

func query(t *testing.T, s *State, num int) Config {
	t.Helper()
	r := run(t, s, CommandArgs{Op: OpQuery, Num: num})
	if r.Err != OK {
		t.Fatalf("query(%d): %v", num, r.Err)
	}
	return r.Config
}

func TestInitialConfigurationIsEmpty(t *testing.T) {
	s := NewState()
	cfg := query(t, s, -1)
	if cfg.Num != 0 || len(cfg.Groups) != 0 || cfg.Shards != ([NShards]int{}) {
		t.Fatalf("unexpected initial config %+v", cfg)
	}
}

func TestJoinLeaveMoveSequence(t *testing.T) {
	s := NewState()

	run(t, s, CommandArgs{Op: OpJoin, Servers: map[int][]string{1: {"a", "b", "c"}}})
	cfg := query(t, s, -1)
	if cfg.Num != 1 || len(cfg.Groups) != 1 {
		t.Fatalf("after first join: %+v", cfg)
	}
	for sh, g := range cfg.Shards {
		if g != 1 {
			t.Fatalf("shard %d owned by %d, want 1", sh, g)
		}
	}

	run(t, s, CommandArgs{Op: OpJoin, Servers: map[int][]string{2: {"d"}, 3: {"e"}}})
	cfg = query(t, s, -1)
	if cfg.Num != 2 || len(cfg.Groups) != 3 {
		t.Fatalf("after second join: %+v", cfg)
	}
	c := counts(cfg.Shards)
	for gid, n := range c {
		if n < NShards/3 || n > NShards/3+1 {
			t.Fatalf("group %d has %d shards: %v", gid, n, c)
		}
	}

	run(t, s, CommandArgs{Op: OpMove, Shard: 0, GID: 3})
	cfg = query(t, s, -1)
	if cfg.Num != 3 || cfg.Shards[0] != 3 {
		t.Fatalf("after move: %+v", cfg)
	}

	run(t, s, CommandArgs{Op: OpLeave, GIDs: []int{3, 1}})
	cfg = query(t, s, -1)
	if cfg.Num != 4 || len(cfg.Groups) != 1 {
		t.Fatalf("after leave: %+v", cfg)
	}
	for sh, g := range cfg.Shards {
		if g != 2 {
			t.Fatalf("shard %d owned by %d, want 2", sh, g)
		}
	}

	run(t, s, CommandArgs{Op: OpLeave, GIDs: []int{2}})
	cfg = query(t, s, -1)
	if cfg.Shards != ([NShards]int{}) || len(cfg.Groups) != 0 {
		t.Fatalf("with no groups every shard must be unassigned: %+v", cfg)
	}
}

func TestQueryHistory(t *testing.T) {
	s := NewState()
	run(t, s, CommandArgs{Op: OpJoin, Servers: map[int][]string{1: {"a"}}})
	run(t, s, CommandArgs{Op: OpJoin, Servers: map[int][]string{2: {"b"}}})
	if cfg := query(t, s, 1); cfg.Num != 1 || len(cfg.Groups) != 1 {
		t.Fatalf("query(1) = %+v", cfg)
	}
	if cfg := query(t, s, 0); cfg.Num != 0 {
		t.Fatalf("query(0) = %+v", cfg)
	}
	if cfg := query(t, s, 99); cfg.Num != 2 {
		t.Fatalf("query beyond the end should return the latest, got %+v", cfg)
	}
}

func TestQueryReturnsIndependentCopy(t *testing.T) {
	s := NewState()
	run(t, s, CommandArgs{Op: OpJoin, Servers: map[int][]string{1: {"a"}}})
	cfg := query(t, s, -1)
	cfg.Groups[1][0] = "tampered"
	cfg.Groups[99] = []string{"x"}
	if again := query(t, s, -1); again.Groups[1][0] != "a" || len(again.Groups) != 1 {
		t.Fatalf("the controller's state was mutated through a query result: %+v", again)
	}
}

func TestInvalidRequestsAreRejected(t *testing.T) {
	s := NewState()
	run(t, s, CommandArgs{Op: OpJoin, Servers: map[int][]string{1: {"a"}}})
	cases := []CommandArgs{
		{Op: OpJoin}, // nothing to join
		{Op: OpJoin, Servers: map[int][]string{0: {"a"}}}, // gid 0 is reserved for "unassigned"
		{Op: OpJoin, Servers: map[int][]string{5: {}}},    // group without servers
		{Op: OpMove, Shard: 0, GID: 42},                   // unknown group
		{Op: OpMove, Shard: NShards, GID: 1},              // shard out of range
		{Op: OpMove, Shard: -1, GID: 1},                   // shard out of range
		{Op: "explode"},                                   // unknown operation
	}
	for _, c := range cases {
		if r := run(t, s, c); r.Err != ErrBadRequest {
			t.Errorf("%+v: expected ErrBadRequest, got %q", c, r.Err)
		}
	}
	if cfg := query(t, s, -1); cfg.Num != 1 {
		t.Fatalf("rejected requests must not create configurations, now at %d", cfg.Num)
	}
}

func TestLeaveOfUnknownGroupStillAdvancesConfig(t *testing.T) {
	s := NewState()
	run(t, s, CommandArgs{Op: OpJoin, Servers: map[int][]string{1: {"a"}}})
	before := query(t, s, -1)
	run(t, s, CommandArgs{Op: OpLeave, GIDs: []int{77}})
	after := query(t, s, -1)
	if after.Shards != before.Shards || len(after.Groups) != 1 {
		t.Fatalf("leave of an unknown group changed the assignment: %+v -> %+v", before, after)
	}
}

func TestDuplicateRequestsApplyOnce(t *testing.T) {
	s := NewState()
	join := CommandArgs{ClientID: 5, Seq: 1, Op: OpJoin, Servers: map[int][]string{1: {"a"}}}
	run(t, s, join)
	run(t, s, join)
	run(t, s, join)
	if cfg := query(t, s, -1); cfg.Num != 1 {
		t.Fatalf("a retried join created %d configurations", cfg.Num)
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	s := NewState()
	run(t, s, CommandArgs{ClientID: 1, Seq: 1, Op: OpJoin, Servers: map[int][]string{1: {"a"}, 2: {"b"}}})
	run(t, s, CommandArgs{ClientID: 1, Seq: 2, Op: OpMove, Shard: 3, GID: 2})

	r := NewState()
	r.Restore(s.Snapshot())
	want, got := query(t, s, -1), query(t, r, -1)
	if want.Num != got.Num || want.Shards != got.Shards || len(want.Groups) != len(got.Groups) {
		t.Fatalf("restored %+v, want %+v", got, want)
	}
	// Sessions survive the snapshot: replaying the last request is a no-op.
	run(t, r, CommandArgs{ClientID: 1, Seq: 2, Op: OpMove, Shard: 3, GID: 2})
	if cfg := query(t, r, -1); cfg.Num != want.Num {
		t.Fatalf("duplicate applied after restore: config %d", cfg.Num)
	}
}
