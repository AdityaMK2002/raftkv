// Command raftkv-demo walks through raftkv's guarantees inside a single
// process, on a simulated network, so you can watch leader election, failover,
// partitions, snapshots and live shard migration happen.
//
//	raftkv-demo kv      # one replicated group: failover, partition, snapshots
//	raftkv-demo shard   # sharded store: join/leave groups under live traffic
//	raftkv-demo all
package main

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/your-username/raftkv/internal/kv"
	"github.com/your-username/raftkv/internal/rpcclient"
	"github.com/your-username/raftkv/internal/shardctrler"
	"github.com/your-username/raftkv/internal/shardkv"
	"github.com/your-username/raftkv/internal/sim"
)

func main() {
	which := "all"
	if len(os.Args) > 1 {
		which = os.Args[1]
	}
	switch which {
	case "kv":
		kvDemo()
	case "shard":
		shardDemo()
	case "all":
		kvDemo()
		fmt.Println()
		shardDemo()
	default:
		fmt.Fprintln(os.Stderr, "usage: raftkv-demo [kv|shard|all]")
		os.Exit(2)
	}
}

func heading(s string) {
	fmt.Printf("\n=== %s\n", s)
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "demo failed:", err)
		os.Exit(1)
	}
}

func mustGet(ck *kv.Clerk, key string) string {
	v, err := ck.Get(key)
	check(err)
	return v
}

func kvDemo() {
	fmt.Println("##### Replicated key-value store: 5 nodes, Raft #####")
	c := sim.NewKVCluster(5, sim.Options{MaxRaftState: 2500, SubmitTimeout: 700 * time.Millisecond})
	defer c.Shutdown()

	heading("1. Leader election")
	leader, ok := c.WaitForLeader(5 * time.Second)
	if !ok {
		check(errors.New("no leader elected"))
	}
	st, _ := c.Status(leader)
	fmt.Printf("node %d won the election for term %d\n", leader, st.Term)

	heading("2. Replicated writes")
	ck := c.Clerk()
	for i := 1; i <= 5; i++ {
		check(ck.Put(fmt.Sprintf("user:%d", i), fmt.Sprintf("alice-%d", i)))
	}
	fmt.Println("wrote 5 keys; user:3 =", mustGet(ck, "user:3"))

	heading("3. Leader crash: the cluster elects a new leader and keeps all data")
	fmt.Printf("crashing leader (node %d)...\n", leader)
	c.Crash(leader)
	check(ck.Put("user:6", "written-after-crash"))
	newLeader, _ := c.WaitForLeader(5 * time.Second)
	st, _ = c.Status(newLeader)
	fmt.Printf("node %d is the new leader (term %d); user:3 = %s, user:6 = %s\n",
		newLeader, st.Term, mustGet(ck, "user:3"), mustGet(ck, "user:6"))

	heading("4. Network partition: a stranded minority leader cannot commit")
	other := (newLeader + 1) % 5
	if other == leader {
		other = (other + 1) % 5
	}
	majority := []int{leader} // the crashed node will rejoin on this side
	for i := 0; i < 5; i++ {
		if i != newLeader && i != other && i != leader {
			majority = append(majority, i)
		}
	}
	fmt.Printf("partitioning {%d, %d} (with the leader) away from %v\n", newLeader, other, majority)
	c.Partition([]int{newLeader, other}, majority)
	stranded := c.ClerkFor(newLeader)
	stranded.Timeout = 2 * time.Second
	err := stranded.Put("user:7", "must-not-commit")
	fmt.Printf("write via the stranded leader: %v\n", describe(err))
	c.Start(leader) // only 2 nodes are up on the majority side: bring the crashed one back
	fmt.Printf("restarted node %d so the majority side has a quorum (3 of 5)\n", leader)
	check(c.ClerkFor(majority...).Put("user:7", "committed-by-majority"))
	fmt.Println("write via the majority side: ok")
	c.Heal()
	fmt.Printf("partition healed; user:7 = %q (the minority's write never happened)\n", mustGet(ck, "user:7"))

	heading("5. Log compaction with snapshots")
	for i := 0; i < 300; i++ {
		check(ck.Put(fmt.Sprintf("bulk:%d", i%30), strings.Repeat("x", 40)))
	}
	time.Sleep(300 * time.Millisecond)
	for i := 0; i < 5; i++ {
		s, _ := c.Status(i)
		fmt.Printf("node %d: log index %-4d snapshot@%-4d raft state %5d bytes, snapshot %5d bytes\n",
			i, s.LastLogIndex, s.SnapshotIndex, c.StateSize(i), c.SnapshotSize(i))
	}
	fmt.Println("(300 writes were applied, yet each node keeps only a short log tail plus a snapshot)")
	fmt.Println("\nkv demo complete.")
}

func describe(err error) string {
	switch {
	case err == nil:
		return "succeeded"
	case errors.Is(err, rpcclient.ErrUnavailable):
		return "refused (no quorum reachable)"
	}
	return err.Error()
}

func shardDemo() {
	fmt.Println("##### Sharded key-value store: controller + replica groups #####")
	c := sim.NewShardCluster(3, sim.Options{MaxRaftState: 20000, SubmitTimeout: 700 * time.Millisecond, PollInterval: 25 * time.Millisecond})
	defer c.Shutdown()
	for _, gid := range []int{100, 101, 102} {
		c.AddGroup(gid, 3)
	}
	ctl := c.CtrlClerk()
	ck := c.Clerk()

	heading("1. One group owns all 16 shards")
	check(c.Join(ctl, 100))
	waitSettled(c, ctl)
	const keys = 200
	for i := 0; i < keys; i++ {
		check(ck.Put(fmt.Sprintf("item:%03d", i), fmt.Sprintf("v%d", i)))
	}
	show(c, ctl)

	heading("2. Groups 101 and 102 join: shards migrate while clients keep working")
	check(c.Join(ctl, 101, 102))
	verifyAll(ck, keys)
	waitSettled(c, ctl)
	show(c, ctl)

	heading("3. Group 100 leaves: its shards are handed to the others")
	check(ctl.Leave([]int{100}))
	verifyAll(ck, keys)
	waitSettled(c, ctl)
	show(c, ctl)

	heading("4. Replica crashes: one node per group goes down, the data stays available")
	for _, gid := range []int{100, 101, 102} {
		c.Group(gid).Crash(0)
	}
	check(ck.Put("item:new", "written-with-replicas-down"))
	verifyAll(ck, keys)
	fmt.Println("all keys readable and writable with one replica down in every group")

	fmt.Println("\nshard demo complete.")
}

func verifyAll(ck *shardkv.Clerk, n int) {
	for i := 0; i < n; i++ {
		v, err := ck.Get(fmt.Sprintf("item:%03d", i))
		check(err)
		if v != fmt.Sprintf("v%d", i) {
			check(fmt.Errorf("item:%03d = %q", i, v))
		}
	}
	fmt.Printf("verified all %d keys\n", n)
}

func waitSettled(c *sim.ShardCluster, ctl *shardctrler.Clerk) {
	cfg, err := ctl.Query(-1)
	check(err)
	if !c.WaitForConfig(cfg.Num, 30*time.Second) {
		check(fmt.Errorf("configuration %d did not settle", cfg.Num))
	}
}

func show(c *sim.ShardCluster, ctl *shardctrler.Clerk) {
	cfg, err := ctl.Query(-1)
	check(err)
	fmt.Printf("configuration %d, shard -> group:\n  ", cfg.Num)
	for _, g := range cfg.Shards {
		fmt.Printf("%d ", g)
	}
	fmt.Println()
	for _, gid := range cfg.GIDs() {
		g := c.Group(gid)
		if l := g.Leader(); l >= 0 {
			if info, ok := c.Info(gid, l); ok {
				fmt.Printf("  group %d: %2d shards, %3d keys stored\n", gid, len(cfg.ShardsOf(gid)), info.Keys)
			}
		}
	}
}
