package shardkv_test

import (
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/your-username/raftkv/internal/kv"
	"github.com/your-username/raftkv/internal/linearize"
	"github.com/your-username/raftkv/internal/rpcclient"
	"github.com/your-username/raftkv/internal/shardctrler"
	"github.com/your-username/raftkv/internal/shardkv"
	"github.com/your-username/raftkv/internal/sim"
)

const settleTimeout = 20 * time.Second

// setup starts a controller and the given groups (3 replicas each) without
// joining any of them.
func setup(t *testing.T, opts sim.Options, gids ...int) (*sim.ShardCluster, *shardctrler.Clerk) {
	t.Helper()
	if opts.SubmitTimeout == 0 {
		opts.SubmitTimeout = 600 * time.Millisecond
	}
	if opts.PollInterval == 0 {
		opts.PollInterval = 25 * time.Millisecond
	}
	c := sim.NewShardCluster(3, opts)
	t.Cleanup(c.Shutdown)
	for _, gid := range gids {
		c.AddGroup(gid, 3)
	}
	if _, ok := c.Ctrl.WaitForLeader(5 * time.Second); !ok {
		t.Fatal("no controller leader")
	}
	return c, c.CtrlClerk()
}

func join(t *testing.T, c *sim.ShardCluster, ck *shardctrler.Clerk, gids ...int) int {
	t.Helper()
	if err := c.Join(ck, gids...); err != nil {
		t.Fatal(err)
	}
	cfg, err := ck.Query(-1)
	if err != nil {
		t.Fatal(err)
	}
	return cfg.Num
}

func leave(t *testing.T, ck *shardctrler.Clerk, gids ...int) int {
	t.Helper()
	if err := ck.Leave(gids); err != nil {
		t.Fatal(err)
	}
	cfg, err := ck.Query(-1)
	if err != nil {
		t.Fatal(err)
	}
	return cfg.Num
}

func settle(t *testing.T, c *sim.ShardCluster, num int) {
	t.Helper()
	if !c.WaitForConfig(num, settleTimeout) {
		t.Fatalf("configuration %d did not settle within %v", num, settleTimeout)
	}
}

func fill(t *testing.T, ck *shardkv.Clerk, n int) map[string]string {
	t.Helper()
	want := make(map[string]string, n)
	for i := 0; i < n; i++ {
		k, v := fmt.Sprintf("key-%03d", i), fmt.Sprintf("value-%d", i)
		if err := ck.Put(k, v); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
		want[k] = v
	}
	return want
}

func verify(t *testing.T, ck *shardkv.Clerk, want map[string]string) {
	t.Helper()
	for k, v := range want {
		got, err := ck.Get(k)
		if err != nil {
			t.Fatalf("get %s: %v", k, err)
		}
		if got != v {
			t.Fatalf("get %s = %q, want %q", k, got, v)
		}
	}
}

func TestKey2ShardIsStableAndSpread(t *testing.T) {
	if shardkv.Key2Shard("hello") != shardkv.Key2Shard("hello") {
		t.Fatal("Key2Shard is not deterministic")
	}
	counts := make([]int, shardkv.NShards)
	const keys = 16000
	for i := 0; i < keys; i++ {
		s := shardkv.Key2Shard(fmt.Sprintf("user:%d", i))
		if s < 0 || s >= shardkv.NShards {
			t.Fatalf("shard %d out of range", s)
		}
		counts[s]++
	}
	for s, n := range counts {
		// Expect ~1000 per shard; allow generous slack.
		if n < 800 || n > 1200 {
			t.Errorf("shard %d received %d of %d keys: poor distribution %v", s, n, keys, counts)
		}
	}
}

func TestSingleGroup(t *testing.T) {
	c, ctl := setup(t, sim.Options{}, 100)
	settle(t, c, join(t, c, ctl, 100))
	ck := c.Clerk()

	if _, err := ck.Get("absent"); !errors.Is(err, kv.ErrKeyNotFound) {
		t.Fatalf("get of missing key: %v", err)
	}
	want := fill(t, ck, 60)
	verify(t, ck, want)
	if err := ck.Append("key-001", "+x"); err != nil {
		t.Fatal(err)
	}
	want["key-001"] += "+x"
	if err := ck.Delete("key-002"); err != nil {
		t.Fatal(err)
	}
	delete(want, "key-002")
	verify(t, ck, want)
	if _, err := ck.Get("key-002"); !errors.Is(err, kv.ErrKeyNotFound) {
		t.Fatalf("deleted key: %v", err)
	}
}

func TestRequestsBeforeAnyGroupJoinsWaitThenSucceed(t *testing.T) {
	c, ctl := setup(t, sim.Options{}, 100)
	ck := c.Clerk()
	done := make(chan error, 1)
	go func() { done <- ck.Put("early", "bird") }()
	time.Sleep(300 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("put completed with no groups: %v", err)
	default:
	}
	settle(t, c, join(t, c, ctl, 100))
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("put never completed after a group joined")
	}
	verify(t, ck, map[string]string{"early": "bird"})
}

func TestJoinsAndLeavesMigrateData(t *testing.T) {
	c, ctl := setup(t, sim.Options{}, 100, 101, 102)
	settle(t, c, join(t, c, ctl, 100))
	ck := c.Clerk()
	want := fill(t, ck, 120)

	steps := []struct {
		name string
		do   func() int
	}{
		{"join 101", func() int { return join(t, c, ctl, 101) }},
		{"join 102", func() int { return join(t, c, ctl, 102) }},
		{"leave 100", func() int { return leave(t, ctl, 100) }},
		{"join 100 again", func() int { return join(t, c, ctl, 100) }},
		{"leave 101", func() int { return leave(t, ctl, 101) }},
	}
	for _, s := range steps {
		num := s.do()
		settle(t, c, num)
		verify(t, ck, want)
		t.Logf("%s: all %d keys intact at config %d", s.name, len(want), num)
	}
}

// Shards are deleted from the old owner after hand-over, so the cluster-wide key
// count equals the number of keys (nothing leaks, nothing is duplicated).
func TestOldOwnersGarbageCollectShards(t *testing.T) {
	c, ctl := setup(t, sim.Options{}, 100, 101)
	settle(t, c, join(t, c, ctl, 100))
	ck := c.Clerk()
	want := fill(t, ck, 100)

	settle(t, c, join(t, c, ctl, 101))
	verify(t, ck, want)

	totals := 0
	for _, gid := range []int{100, 101} {
		g := c.Group(gid)
		info, ok := c.Info(gid, g.Leader())
		if !ok {
			t.Fatalf("group %d has no leader", gid)
		}
		totals += info.Keys
		for s, st := range info.Shards {
			if st != shardkv.Serving && st != shardkv.Invalid {
				t.Errorf("group %d shard %d is stuck in state %v", gid, s, st)
			}
		}
		if info.Keys == 0 {
			t.Errorf("group %d holds no keys after the rebalance", gid)
		}
	}
	if totals != len(want) {
		t.Fatalf("groups hold %d keys in total, expected exactly %d (stale copies were not collected)", totals, len(want))
	}
}

// A retried request must not be applied twice just because its shard moved to
// another group in between: the dedup table travels with the shard.
func TestDeduplicationSurvivesMigration(t *testing.T) {
	c, ctl := setup(t, sim.Options{}, 100, 101)
	settle(t, c, join(t, c, ctl, 100))
	ck := c.Clerk()

	const key = "counter"
	shard := shardkv.Key2Shard(key)
	if err := ck.Put(key, "0"); err != nil {
		t.Fatal(err)
	}

	send := func(gid int, args *shardkv.CommandArgs) shardkv.CommandReply {
		cfg, _ := ctl.Query(-1)
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			for _, name := range cfg.Groups[gid] {
				var reply shardkv.CommandReply
				if err := c.Net.Dial("", name).Call(shardkv.MethodCommand, args, &reply); err == nil && (reply.Err == shardkv.OK) {
					return reply
				}
			}
			time.Sleep(30 * time.Millisecond)
		}
		t.Fatalf("request to group %d never succeeded", gid)
		return shardkv.CommandReply{}
	}

	args := &shardkv.CommandArgs{ClientID: 777, Seq: 1, Op: kv.OpAppend, Key: key, Value: "+once"}
	send(100, args)

	// Move the key's shard to the other group and wait for the hand-over.
	settle(t, c, join(t, c, ctl, 101))
	if err := ctl.Move(shard, 101); err != nil {
		t.Fatal(err)
	}
	cfg, _ := ctl.Query(-1)
	settle(t, c, cfg.Num)

	send(101, args) // the client's retry lands on the new owner
	got, err := ck.Get(key)
	if err != nil || got != "0+once" {
		t.Fatalf("value is %q (err %v); the retried append was applied twice or lost", got, err)
	}
}

func TestSnapshotsWithMigration(t *testing.T) {
	c, ctl := setup(t, sim.Options{MaxRaftState: 3000}, 100, 101, 102)
	settle(t, c, join(t, c, ctl, 100))
	ck := c.Clerk()
	pad := strings.Repeat("x", 100)
	want := map[string]string{}
	for i := 0; i < 150; i++ {
		k := fmt.Sprintf("k%03d", i)
		want[k] = fmt.Sprintf("%d-%s", i, pad)
		if err := ck.Put(k, want[k]); err != nil {
			t.Fatal(err)
		}
	}
	settle(t, c, join(t, c, ctl, 101, 102))
	verify(t, ck, want)
	for _, gid := range []int{100, 101, 102} {
		g := c.Group(gid)
		for i := 0; i < 3; i++ {
			g.Restart(i)
		}
	}
	verify(t, ck, want)
	settle(t, c, leave(t, ctl, 100))
	verify(t, ck, want)
}

func TestPersistenceAcrossFullRestart(t *testing.T) {
	c, ctl := setup(t, sim.Options{}, 100, 101)
	settle(t, c, join(t, c, ctl, 100, 101))
	ck := c.Clerk()
	want := fill(t, ck, 80)

	for _, gid := range []int{100, 101} {
		for i := 0; i < 3; i++ {
			c.Group(gid).Restart(i)
		}
	}
	for i := 0; i < 3; i++ {
		c.Ctrl.Restart(i)
	}
	verify(t, ck, want)
	if err := ck.Put("after", "restart"); err != nil {
		t.Fatal(err)
	}
}

// If one group is down, only the shards it owns are unavailable; every other
// shard keeps serving. Once it returns, everything works again.
func TestFailedGroupOnlyAffectsItsOwnShards(t *testing.T) {
	c, ctl := setup(t, sim.Options{}, 100, 101, 102)
	settle(t, c, join(t, c, ctl, 100, 101, 102))
	ck := c.Clerk()
	want := fill(t, ck, 90)
	cfg, _ := ctl.Query(-1)

	g := c.Group(101)
	for i := 0; i < 3; i++ {
		g.Crash(i)
	}

	impatient := c.Clerk()
	impatient.Timeout = 1500 * time.Millisecond
	served, blocked := 0, 0
	for k, v := range want {
		owner := cfg.Shards[shardkv.Key2Shard(k)]
		if owner == 101 && blocked >= 2 {
			continue // each blocked probe costs a full client timeout; two suffice
		}
		got, err := impatient.Get(k)
		if owner == 101 {
			if !errors.Is(err, rpcclient.ErrUnavailable) {
				t.Fatalf("key %s belongs to the dead group but get returned (%q, %v)", k, got, err)
			}
			blocked++
			continue
		}
		if err != nil || got != v {
			t.Fatalf("key %s (group %d) should still be served: (%q, %v)", k, owner, got, err)
		}
		served++
		if blocked >= 2 && served >= 20 {
			break
		}
	}
	if served == 0 || blocked == 0 {
		t.Fatalf("test did not exercise both cases (served %d, blocked %d)", served, blocked)
	}

	for i := 0; i < 3; i++ {
		g.Start(i)
	}
	verify(t, ck, want)
}

// While a new group is unreachable, shards that are not moving to it must stay
// available even though a reconfiguration is stuck half way.
func TestShardsNotMovingStayAvailableDuringStuckMigration(t *testing.T) {
	c, ctl := setup(t, sim.Options{}, 100, 101, 102)
	settle(t, c, join(t, c, ctl, 100, 101))
	ck := c.Clerk()
	want := fill(t, ck, 80)
	before, _ := ctl.Query(-1)

	for i := 0; i < 3; i++ {
		c.Group(102).Crash(i) // the newcomer is down when it joins
	}
	num := join(t, c, ctl, 102)
	after, _ := ctl.Query(-1)
	time.Sleep(500 * time.Millisecond) // old owners apply the new configuration

	impatient := c.Clerk()
	impatient.Timeout = 1500 * time.Millisecond
	checked := 0
	for k, v := range want {
		s := shardkv.Key2Shard(k)
		if before.Shards[s] != after.Shards[s] {
			continue // this shard is moving to the dead group
		}
		got, err := impatient.Get(k)
		if err != nil || got != v {
			t.Fatalf("key %s was not moving but is unavailable: (%q, %v)", k, got, err)
		}
		checked++
		if checked >= 25 {
			break
		}
	}
	if checked == 0 {
		t.Fatal("no stationary keys were checked")
	}

	for i := 0; i < 3; i++ {
		c.Group(102).Start(i)
	}
	settle(t, c, num)
	verify(t, ck, want)
}

// Clients keep appending while groups join and leave. Every token must end up
// in the store exactly once.
func testConcurrentReconfiguration(t *testing.T, unreliable bool) {
	c, ctl := setup(t, sim.Options{Unreliable: unreliable}, 100, 101, 102, 103)
	settle(t, c, join(t, c, ctl, 100))

	const clients, keysPerClient = 4, 4
	var stop atomic.Bool
	var wg sync.WaitGroup
	counts := make([][]int, clients)
	for ci := range counts {
		counts[ci] = make([]int, keysPerClient)
	}
	for ci := 0; ci < clients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			ck := c.Clerk()
			for i := 0; !stop.Load(); i++ {
				ki := i % keysPerClient
				key := fmt.Sprintf("c%d-k%d", ci, ki)
				tok := fmt.Sprintf("<%d>", counts[ci][ki])
				if err := ck.Append(key, tok); err != nil {
					t.Errorf("append: %v", err)
					return
				}
				counts[ci][ki]++
			}
		}(ci)
	}

	time.Sleep(300 * time.Millisecond)
	plan := []func() int{
		func() int { return join(t, c, ctl, 101) },
		func() int { return join(t, c, ctl, 102, 103) },
		func() int { return leave(t, ctl, 100) },
		func() int { return leave(t, ctl, 101) },
		func() int { return join(t, c, ctl, 100) },
	}
	last := 0
	for _, step := range plan {
		last = step()
		time.Sleep(400 * time.Millisecond)
	}
	settle(t, c, last)
	stop.Store(true)
	wg.Wait()
	c.Net.SetReliable(true)

	ck := c.Clerk()
	for ci := 0; ci < clients; ci++ {
		for ki := 0; ki < keysPerClient; ki++ {
			key := fmt.Sprintf("c%d-k%d", ci, ki)
			var sb strings.Builder
			for n := 0; n < counts[ci][ki]; n++ {
				fmt.Fprintf(&sb, "<%d>", n)
			}
			got, err := ck.Get(key)
			if counts[ci][ki] == 0 {
				continue
			}
			if err != nil || got != sb.String() {
				t.Fatalf("key %s:\n got  %q (err %v)\n want %q", key, got, err, sb.String())
			}
		}
	}
}

func TestConcurrentReconfiguration(t *testing.T) { testConcurrentReconfiguration(t, false) }

func TestConcurrentReconfigurationUnreliable(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	testConcurrentReconfiguration(t, true)
}

// Everything at once: lossy network, replica crashes in every group, and live
// reconfiguration, with the full history checked for linearizability.
func TestLinearizableUnderReconfigurationAndFailures(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	c, ctl := setup(t, sim.Options{Unreliable: true, MaxRaftState: 6000}, 100, 101, 102)
	settle(t, c, join(t, c, ctl, 100))

	const clients, ops = 4, 25
	keys := []string{"alpha", "bravo", "charlie", "delta", "echo"}
	var hist linearize.History
	var wg sync.WaitGroup
	var done atomic.Bool

	for ci := 0; ci < clients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			ck := c.Clerk()
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(ci)))
			for i := 0; i < ops; i++ {
				key := keys[rng.Intn(len(keys))]
				val := fmt.Sprintf("<%d.%d>", ci, i)
				var id int
				var err error
				switch rng.Intn(8) {
				case 0, 1:
					id = hist.Begin(ci, linearize.Put, key, val)
					err = ck.Put(key, val)
					finish(&hist, id, err, "", false)
				case 2, 3, 4:
					id = hist.Begin(ci, linearize.Append, key, val)
					err = ck.Append(key, val)
					finish(&hist, id, err, "", false)
				case 5:
					id = hist.Begin(ci, linearize.Delete, key, "")
					err = ck.Delete(key)
					finish(&hist, id, err, "", false)
				default:
					id = hist.Begin(ci, linearize.Get, key, "")
					var v string
					v, err = ck.Get(key)
					if errors.Is(err, kv.ErrKeyNotFound) {
						hist.End(id, "", false)
					} else {
						finish(&hist, id, err, v, true)
					}
				}
			}
		}(ci)
	}

	chaos := make(chan struct{})
	go func() {
		defer close(chaos)
		rng := rand.New(rand.NewSource(time.Now().UnixNano()))
		steps := []func(){
			func() { _ = c.Join(ctl, 101) },
			func() { _ = c.Join(ctl, 102) },
			func() { _ = ctl.Leave([]int{100}) },
			func() { _ = c.Join(ctl, 100) },
			func() { _ = ctl.Leave([]int{101}) },
			func() { _ = c.Join(ctl, 101) },
		}
		for _, step := range steps {
			if done.Load() {
				return
			}
			time.Sleep(time.Duration(300+rng.Intn(300)) * time.Millisecond)
			gid := []int{100, 101, 102}[rng.Intn(3)]
			g := c.Group(gid)
			victim := rng.Intn(3)
			g.Crash(victim) // at most one replica per group is down
			step()
			time.Sleep(time.Duration(200+rng.Intn(300)) * time.Millisecond)
			g.Start(victim)
		}
	}()

	wg.Wait()
	done.Store(true)
	<-chaos

	all := hist.Ops()
	t.Logf("checking %d operations", len(all))
	if ok, msg := linearize.Check(all); !ok {
		t.Fatalf("history is not linearizable:\n%s", msg)
	}
}

func finish(h *linearize.History, id int, err error, out string, found bool) {
	if err != nil {
		h.Fail(id)
		return
	}
	h.End(id, out, found)
}
