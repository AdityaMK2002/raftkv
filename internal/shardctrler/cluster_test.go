package shardctrler_test

import (
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/your-username/raftkv/internal/sim"
)

func newCtrl(t *testing.T, n int, opts sim.Options) *sim.ShardCluster {
	t.Helper()
	if opts.SubmitTimeout == 0 {
		opts.SubmitTimeout = 600 * time.Millisecond
	}
	c := sim.NewShardCluster(n, opts)
	t.Cleanup(c.Shutdown)
	if _, ok := c.Ctrl.WaitForLeader(5 * time.Second); !ok {
		t.Fatal("no controller leader")
	}
	return c
}

func TestControllerJoinLeaveQuery(t *testing.T) {
	c := newCtrl(t, 3, sim.Options{})
	ck := c.CtrlClerk()

	cfg, err := ck.Query(-1)
	if err != nil || cfg.Num != 0 {
		t.Fatalf("initial query: %+v, %v", cfg, err)
	}
	if err := ck.Join(map[int][]string{100: {"a", "b", "c"}}); err != nil {
		t.Fatal(err)
	}
	if err := ck.Join(map[int][]string{101: {"d", "e", "f"}}); err != nil {
		t.Fatal(err)
	}
	cfg, _ = ck.Query(-1)
	if cfg.Num != 2 || len(cfg.Groups) != 2 {
		t.Fatalf("unexpected config %+v", cfg)
	}
	if err := ck.Leave([]int{100}); err != nil {
		t.Fatal(err)
	}
	cfg, _ = ck.Query(-1)
	for s, g := range cfg.Shards {
		if g != 101 {
			t.Fatalf("shard %d is owned by %d after group 100 left", s, g)
		}
	}
	if err := ck.Move(0, 999); err == nil {
		t.Fatal("moving a shard to an unknown group must fail")
	}
}

func TestControllerSurvivesLeaderCrash(t *testing.T) {
	c := newCtrl(t, 3, sim.Options{})
	ck := c.CtrlClerk()
	if err := ck.Join(map[int][]string{1: {"a"}}); err != nil {
		t.Fatal(err)
	}
	c.Ctrl.Crash(c.Ctrl.Leader())
	if err := ck.Join(map[int][]string{2: {"b"}}); err != nil {
		t.Fatal(err)
	}
	cfg, err := ck.Query(-1)
	if err != nil || cfg.Num != 2 || len(cfg.Groups) != 2 {
		t.Fatalf("config %+v, err %v", cfg, err)
	}
}

// Concurrent operators racing: every join must be applied exactly once and all
// clients must see one single, consistent history of configurations.
func TestControllerConcurrentJoinsAreConsistent(t *testing.T) {
	c := newCtrl(t, 3, sim.Options{Unreliable: true})
	const clients = 6
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if err := c.CtrlClerk().Join(map[int][]string{i + 1: {fmt.Sprintf("s%d", i)}}); err != nil {
				t.Errorf("join: %v", err)
			}
		}(i)
	}
	wg.Wait()
	c.Net.SetReliable(true)

	ck := c.CtrlClerk()
	latest, err := ck.Query(-1)
	if err != nil {
		t.Fatal(err)
	}
	if latest.Num != clients || len(latest.Groups) != clients {
		t.Fatalf("expected %d configs and groups, got %+v", clients, latest)
	}
	// Each configuration must differ from the next by exactly one group.
	prev, _ := ck.Query(0)
	for n := 1; n <= latest.Num; n++ {
		cur, _ := ck.Query(n)
		if len(cur.Groups) != len(prev.Groups)+1 {
			t.Fatalf("config %d has %d groups, previous had %d", n, len(cur.Groups), len(prev.Groups))
		}
		prev = cur
	}
}

// Whichever replica ends up leader after repeated failovers, it must serve the
// very same configuration history: all replicas compute identical state.
func TestControllerStateSurvivesRepeatedFailovers(t *testing.T) {
	c := newCtrl(t, 3, sim.Options{})
	ck := c.CtrlClerk()
	for g := 1; g <= 5; g++ {
		if err := ck.Join(map[int][]string{g: {fmt.Sprintf("s%d", g)}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := ck.Leave([]int{2, 4}); err != nil {
		t.Fatal(err)
	}
	want, _ := ck.Query(-1)

	time.Sleep(200 * time.Millisecond)
	for round := 0; round < 3; round++ {
		leader := c.Ctrl.Leader()
		c.Ctrl.Crash(leader)
		got, err := ck.Query(-1)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("configuration diverged after failover:\n got %+v\nwant %+v", got, want)
		}
		c.Ctrl.Start(leader)
		time.Sleep(300 * time.Millisecond)
	}
}

func TestControllerPersistsAcrossRestart(t *testing.T) {
	c := newCtrl(t, 3, sim.Options{MaxRaftState: 800})
	ck := c.CtrlClerk()
	for g := 1; g <= 12; g++ {
		if err := ck.Join(map[int][]string{g: {fmt.Sprintf("server-%d-a", g), fmt.Sprintf("server-%d-b", g)}}); err != nil {
			t.Fatal(err)
		}
	}
	want, _ := ck.Query(-1)
	for i := 0; i < 3; i++ {
		c.Ctrl.Restart(i)
	}
	got, err := ck.Query(-1)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("after restart: %+v (err %v), want %+v", got, err, want)
	}
	if snapped := c.Ctrl.SnapshotSize(0); snapped == 0 {
		t.Log("note: controller never snapshotted (threshold not reached)")
	}
}
