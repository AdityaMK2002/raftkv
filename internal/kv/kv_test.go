package kv_test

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
	"github.com/your-username/raftkv/internal/sim"
)

func newCluster(t *testing.T, n int, opts sim.Options) *sim.KVCluster {
	t.Helper()
	if opts.SubmitTimeout == 0 {
		opts.SubmitTimeout = 600 * time.Millisecond
	}
	c := sim.NewKVCluster(n, opts)
	t.Cleanup(c.Shutdown)
	if _, ok := c.WaitForLeader(5 * time.Second); !ok {
		t.Fatal("no leader elected")
	}
	return c
}

func mustGet(t *testing.T, ck *kv.Clerk, key, want string) {
	t.Helper()
	got, err := ck.Get(key)
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	if got != want {
		t.Fatalf("Get(%q) = %q, want %q", key, got, want)
	}
}

func TestBasicOperations(t *testing.T) {
	c := newCluster(t, 3, sim.Options{})
	ck := c.Clerk()

	if _, err := ck.Get("missing"); !errors.Is(err, kv.ErrKeyNotFound) {
		t.Fatalf("Get of missing key: %v", err)
	}
	if err := ck.Put("name", "ada"); err != nil {
		t.Fatal(err)
	}
	mustGet(t, ck, "name", "ada")
	if err := ck.Put("name", "grace"); err != nil {
		t.Fatal(err)
	}
	mustGet(t, ck, "name", "grace")
	if err := ck.Append("name", "-hopper"); err != nil {
		t.Fatal(err)
	}
	mustGet(t, ck, "name", "grace-hopper")
	if err := ck.Append("new", "x"); err != nil {
		t.Fatal(err)
	}
	mustGet(t, ck, "new", "x")
	if err := ck.Delete("name"); err != nil {
		t.Fatal(err)
	}
	if _, err := ck.Get("name"); !errors.Is(err, kv.ErrKeyNotFound) {
		t.Fatalf("deleted key still readable: %v", err)
	}
	if err := ck.Delete("name"); err != nil {
		t.Fatalf("deleting a missing key: %v", err)
	}
	if err := ck.Put("empty", ""); err != nil {
		t.Fatal(err)
	}
	mustGet(t, ck, "empty", "")
}

func TestEmptyKeyRejected(t *testing.T) {
	c := newCluster(t, 3, sim.Options{})
	if err := c.Clerk().Put("", "v"); err == nil {
		t.Fatal("empty key should be rejected")
	}
}

// Every replica must hold the data, not just the leader.
func TestReplicatedToAllNodes(t *testing.T) {
	c := newCluster(t, 3, sim.Options{})
	ck := c.Clerk()
	for i := 0; i < 20; i++ {
		if err := ck.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(300 * time.Millisecond) // let followers apply
	for i := 0; i < 3; i++ {
		st, _ := c.Status(i)
		if st.LastApplied < 20 {
			t.Errorf("replica %d only applied up to %d", i, st.LastApplied)
		}
	}
}

func TestConcurrentClientsDisjointKeys(t *testing.T) {
	c := newCluster(t, 3, sim.Options{})
	const clients, ops = 6, 25
	var wg sync.WaitGroup
	for ci := 0; ci < clients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			ck := c.Clerk()
			key := fmt.Sprintf("key-%d", ci)
			want := ""
			for i := 0; i < ops; i++ {
				tok := fmt.Sprintf("<%d.%d>", ci, i)
				if err := ck.Append(key, tok); err != nil {
					t.Errorf("append: %v", err)
					return
				}
				want += tok
			}
			got, err := ck.Get(key)
			if err != nil || got != want {
				t.Errorf("client %d: got %q (err %v), want %q", ci, got, err, want)
			}
		}(ci)
	}
	wg.Wait()
}

// Many clients append to ONE key. Afterwards every token must appear exactly
// once (no loss, no duplication) and each client's tokens must be in order.
func TestConcurrentAppendsOneKey(t *testing.T) {
	c := newCluster(t, 3, sim.Options{})
	const clients, ops = 5, 20
	var wg sync.WaitGroup
	for ci := 0; ci < clients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			ck := c.Clerk()
			for i := 0; i < ops; i++ {
				if err := ck.Append("shared", fmt.Sprintf("<%d.%d>", ci, i)); err != nil {
					t.Errorf("append: %v", err)
					return
				}
			}
		}(ci)
	}
	wg.Wait()
	checkAppends(t, c.Clerk(), "shared", clients, ops)
}

func checkAppends(t *testing.T, ck *kv.Clerk, key string, clients, ops int) {
	t.Helper()
	got, err := ck.Get(key)
	if err != nil {
		t.Fatal(err)
	}
	for ci := 0; ci < clients; ci++ {
		last := -1
		for i := 0; i < ops; i++ {
			tok := fmt.Sprintf("<%d.%d>", ci, i)
			switch n := strings.Count(got, tok); {
			case n == 0:
				t.Errorf("token %s was lost", tok)
			case n > 1:
				t.Errorf("token %s was applied %d times", tok, n)
			default:
				if pos := strings.Index(got, tok); pos < last {
					t.Errorf("token %s is out of order", tok)
				} else {
					last = pos
				}
			}
		}
	}
}

// Retries over a lossy network must not duplicate non-idempotent appends.
func TestExactlyOnceOverUnreliableNetwork(t *testing.T) {
	c := newCluster(t, 5, sim.Options{Unreliable: true})
	const clients, ops = 4, 15
	var wg sync.WaitGroup
	for ci := 0; ci < clients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			ck := c.Clerk()
			for i := 0; i < ops; i++ {
				if err := ck.Append("log", fmt.Sprintf("<%d.%d>", ci, i)); err != nil {
					t.Errorf("append: %v", err)
					return
				}
			}
		}(ci)
	}
	wg.Wait()
	c.Net.SetReliable(true)
	checkAppends(t, c.Clerk(), "log", clients, ops)
}

// The same request delivered twice to the server (as happens when a reply is
// lost and the client retries) must be applied once.
func TestServerDeduplicatesRepeatedRequest(t *testing.T) {
	c := newCluster(t, 3, sim.Options{})
	if err := c.Clerk().Put("k", "start"); err != nil {
		t.Fatal(err)
	}
	args := &kv.CommandArgs{ClientID: 424242, Seq: 1, Op: kv.OpAppend, Key: "k", Value: "+x"}
	deliver := func() kv.CommandReply {
		for attempt := 0; attempt < 100; attempt++ {
			for i := 0; i < 3; i++ {
				var reply kv.CommandReply
				if err := c.Net.Dial("", c.Name(i)).Call(kv.MethodCommand, args, &reply); err == nil && reply.Err == kv.OK {
					return reply
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatal("request never succeeded")
		return kv.CommandReply{}
	}
	deliver()
	deliver()
	deliver()
	mustGet(t, c.Clerk(), "k", "start+x")
}

func TestOperationsSurviveLeaderCrash(t *testing.T) {
	c := newCluster(t, 5, sim.Options{})
	ck := c.Clerk()
	for i := 0; i < 10; i++ {
		if err := ck.Put(fmt.Sprintf("k%d", i), "before"); err != nil {
			t.Fatal(err)
		}
	}
	for round := 0; round < 2; round++ {
		leader, _ := c.WaitForLeader(2 * time.Second)
		c.Crash(leader)
		for i := 0; i < 10; i++ {
			if err := ck.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("after-%d", round)); err != nil {
				t.Fatal(err)
			}
		}
	}
	for i := 0; i < 10; i++ {
		mustGet(t, ck, fmt.Sprintf("k%d", i), "after-1")
	}
}

func TestMinorityFailureTolerated(t *testing.T) {
	c := newCluster(t, 5, sim.Options{})
	ck := c.Clerk()
	if err := ck.Put("k", "v1"); err != nil {
		t.Fatal(err)
	}
	c.Crash(0)
	c.Crash(1)
	if err := ck.Put("k", "v2"); err != nil {
		t.Fatalf("2 of 5 nodes down should be tolerated: %v", err)
	}
	mustGet(t, ck, "k", "v2")
}

func TestNoProgressWithoutQuorum(t *testing.T) {
	c := newCluster(t, 5, sim.Options{})
	ck := c.Clerk()
	if err := ck.Put("k", "v1"); err != nil {
		t.Fatal(err)
	}
	c.Crash(0)
	c.Crash(1)
	c.Crash(2)

	impatient := c.Clerk()
	impatient.Timeout = 1500 * time.Millisecond
	if err := impatient.Put("k", "lost"); !errors.Is(err, rpcclient.ErrUnavailable) {
		t.Fatalf("write without a quorum must not succeed, got %v", err)
	}

	// Bring a node back: quorum again. The timed-out write is *ambiguous*: if a
	// surviving node was the leader it already holds the entry in its log and may
	// commit it now, which linearizability permits for an operation that never
	// returned success. What must hold is that the store has exactly one of the
	// two values, and that every later read agrees with it.
	c.Start(0)
	first, err := ck.Get("k")
	if err != nil {
		t.Fatal(err)
	}
	if first != "v1" && first != "lost" {
		t.Fatalf("Get(k) = %q, want v1 or the ambiguous write %q", first, "lost")
	}
	for i := 0; i < 5; i++ {
		mustGet(t, ck, "k", first)
	}
}

// A leader stranded in a minority partition must not serve reads or writes,
// while the majority elects a new leader and carries on.
func TestMinorityPartitionCannotCommit(t *testing.T) {
	c := newCluster(t, 5, sim.Options{})
	ck := c.Clerk()
	if err := ck.Put("shared", "v1"); err != nil {
		t.Fatal(err)
	}

	old, _ := c.WaitForLeader(2 * time.Second)
	buddy := (old + 1) % 5
	var majority []int
	for i := 0; i < 5; i++ {
		if i != old && i != buddy {
			majority = append(majority, i)
		}
	}
	c.Partition([]int{old, buddy}, majority)

	// A client that can only reach the stranded leader is stuck.
	stranded := c.ClerkFor(old)
	stranded.Timeout = 1500 * time.Millisecond
	if err := stranded.Put("stranded", "never"); !errors.Is(err, rpcclient.ErrUnavailable) {
		t.Fatalf("minority leader accepted a write: %v", err)
	}
	if _, err := stranded.Get("shared"); !errors.Is(err, rpcclient.ErrUnavailable) {
		t.Fatalf("minority leader served a (possibly stale) read: %v", err)
	}

	// The majority side keeps working.
	majClerk := c.ClerkFor(majority...)
	if err := majClerk.Put("shared", "v2"); err != nil {
		t.Fatalf("majority partition should make progress: %v", err)
	}

	c.Heal()
	mustGet(t, ck, "shared", "v2")
	if _, err := ck.Get("stranded"); !errors.Is(err, kv.ErrKeyNotFound) {
		t.Fatalf("write rejected by the minority became visible: %v", err)
	}
}

func TestPersistenceAcrossFullRestart(t *testing.T) {
	c := newCluster(t, 3, sim.Options{})
	ck := c.Clerk()
	for i := 0; i < 30; i++ {
		if err := ck.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 3; i++ {
		c.Restart(i)
	}
	if _, ok := c.WaitForLeader(5 * time.Second); !ok {
		t.Fatal("no leader after restart")
	}
	for i := 0; i < 30; i++ {
		mustGet(t, ck, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
	}
	if err := ck.Put("after", "restart"); err != nil {
		t.Fatal(err)
	}
	mustGet(t, ck, "after", "restart")
}

// A client retry that straddles a full-cluster restart must still be applied
// once: the session table has to be recovered along with the data.
func TestExactlyOnceAcrossRestart(t *testing.T) {
	c := newCluster(t, 3, sim.Options{MaxRaftState: 1500})
	args := &kv.CommandArgs{ClientID: 99, Seq: 1, Op: kv.OpAppend, Key: "k", Value: "x"}
	send := func() {
		for attempt := 0; attempt < 200; attempt++ {
			for i := 0; i < 3; i++ {
				var reply kv.CommandReply
				if err := c.Net.Dial("", c.Name(i)).Call(kv.MethodCommand, args, &reply); err == nil && reply.Err == kv.OK {
					return
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Fatal("request never succeeded")
	}
	send()
	// Push enough traffic through that the session table lives in snapshots.
	ck := c.Clerk()
	for i := 0; i < 60; i++ {
		if err := ck.Put(fmt.Sprintf("pad%d", i), strings.Repeat("p", 50)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 3; i++ {
		c.Restart(i)
	}
	send() // the "retry"
	mustGet(t, ck, "k", "x")
}

func TestSnapshotsBoundLogSize(t *testing.T) {
	const maxState = 2000
	c := newCluster(t, 3, sim.Options{MaxRaftState: maxState})
	ck := c.Clerk()
	big := strings.Repeat("v", 64)
	for i := 0; i < 300; i++ {
		if err := ck.Put(fmt.Sprintf("k%d", i%25), big); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(300 * time.Millisecond)
	for i := 0; i < 3; i++ {
		if size := c.StateSize(i); size > 8*maxState {
			t.Errorf("replica %d raft state is %d bytes; snapshotting should keep it near %d", i, size, maxState)
		}
		if c.SnapshotSize(i) == 0 {
			t.Errorf("replica %d never took a snapshot", i)
		}
	}
	for i := 0; i < 25; i++ {
		mustGet(t, ck, fmt.Sprintf("k%d", i), big)
	}
}

func TestRestartFromSnapshot(t *testing.T) {
	c := newCluster(t, 3, sim.Options{MaxRaftState: 1500})
	ck := c.Clerk()
	for i := 0; i < 100; i++ {
		if err := ck.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 3; i++ {
		c.Restart(i)
	}
	for i := 0; i < 100; i++ {
		mustGet(t, ck, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
	}
}

// A replica that was down while the others compacted their logs can only catch
// up via InstallSnapshot.
func TestLaggingReplicaCatchesUpViaSnapshot(t *testing.T) {
	c := newCluster(t, 3, sim.Options{MaxRaftState: 1500})
	ck := c.Clerk()
	if err := ck.Put("seed", "x"); err != nil {
		t.Fatal(err)
	}
	laggard := (c.Leader() + 1) % 3
	c.Crash(laggard)
	for i := 0; i < 150; i++ {
		if err := ck.Put(fmt.Sprintf("k%d", i%40), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	c.Start(laggard)

	deadline := time.Now().Add(10 * time.Second)
	for {
		st, ok := c.Status(laggard)
		lead, _ := c.Status(c.Leader())
		if ok && st.SnapshotIndex > 0 && st.LastApplied >= lead.CommitIndex-1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("replica %d did not catch up: %+v (leader %+v)", laggard, st, lead)
		}
		time.Sleep(50 * time.Millisecond)
	}
	// Now make the laggard the only way to reach a quorum, proving it has the data.
	other := (laggard + 1) % 3
	if other == c.Leader() {
		other = (laggard + 2) % 3
	}
	c.Crash(other)
	for i := 110; i < 150; i++ {
		mustGet(t, ck, fmt.Sprintf("k%d", i%40), fmt.Sprintf("v%d", i))
	}
}

// The big one: concurrent clients hammer a few keys over a lossy network while
// nodes are isolated and crashed. Afterwards the full history of what every
// client observed must be linearizable.
func TestLinearizableUnderChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	c := newCluster(t, 5, sim.Options{Unreliable: true, MaxRaftState: 4000})

	const clients, opsPerClient = 5, 30
	keys := []string{"a", "b", "c"}
	var hist linearize.History
	var wg sync.WaitGroup
	var done atomic.Bool

	for ci := 0; ci < clients; ci++ {
		wg.Add(1)
		go func(ci int) {
			defer wg.Done()
			ck := c.Clerk()
			rng := rand.New(rand.NewSource(int64(ci) + time.Now().UnixNano()))
			for i := 0; i < opsPerClient; i++ {
				key := keys[rng.Intn(len(keys))]
				val := fmt.Sprintf("<%d.%d>", ci, i)
				switch rng.Intn(10) {
				case 0, 1, 2:
					id := hist.Begin(ci, linearize.Put, key, val)
					if err := ck.Put(key, val); err != nil {
						hist.Fail(id)
					} else {
						hist.End(id, "", false)
					}
				case 3, 4, 5:
					id := hist.Begin(ci, linearize.Append, key, val)
					if err := ck.Append(key, val); err != nil {
						hist.Fail(id)
					} else {
						hist.End(id, "", false)
					}
				case 6:
					id := hist.Begin(ci, linearize.Delete, key, "")
					if err := ck.Delete(key); err != nil {
						hist.Fail(id)
					} else {
						hist.End(id, "", false)
					}
				default:
					id := hist.Begin(ci, linearize.Get, key, "")
					v, err := ck.Get(key)
					switch {
					case err == nil:
						hist.End(id, v, true)
					case errors.Is(err, kv.ErrKeyNotFound):
						hist.End(id, "", false)
					default:
						hist.Fail(id)
					}
				}
			}
		}(ci)
	}

	// Chaos: never more than two of five replicas are affected at once, so a
	// quorum always exists and clients can finish.
	chaosDone := make(chan struct{})
	go func() {
		defer close(chaosDone)
		rng := rand.New(rand.NewSource(time.Now().UnixNano()))
		for !done.Load() {
			time.Sleep(time.Duration(200+rng.Intn(300)) * time.Millisecond)
			a, b := rng.Intn(5), rng.Intn(5)
			switch rng.Intn(3) {
			case 0:
				c.Isolate(a)
				c.Isolate(b)
				time.Sleep(time.Duration(300+rng.Intn(500)) * time.Millisecond)
				c.Rejoin(a)
				c.Rejoin(b)
			case 1:
				c.Crash(a)
				time.Sleep(time.Duration(200+rng.Intn(400)) * time.Millisecond)
				c.Start(a)
			case 2:
				c.Partition([]int{a}, otherThan(a))
				time.Sleep(time.Duration(300+rng.Intn(400)) * time.Millisecond)
				c.Heal()
			}
		}
	}()

	wg.Wait()
	done.Store(true)
	<-chaosDone
	c.Heal()

	ops := hist.Ops()
	pending := 0
	for _, op := range ops {
		if op.End == linearize.Pending {
			pending++
		}
	}
	t.Logf("checking %d operations (%d with unknown outcome)", len(ops), pending)
	if ok, msg := linearize.Check(ops); !ok {
		t.Fatalf("history is not linearizable:\n%s", msg)
	}
}

func otherThan(x int) []int {
	var out []int
	for i := 0; i < 5; i++ {
		if i != x {
			out = append(out, i)
		}
	}
	return out
}
