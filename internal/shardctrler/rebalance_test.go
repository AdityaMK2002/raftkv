package shardctrler

import (
	"math/rand"
	"reflect"
	"sort"
	"testing"
)

func groupsOf(gids ...int) map[int][]string {
	m := make(map[int][]string, len(gids))
	for _, g := range gids {
		m[g] = []string{"s"}
	}
	return m
}

func counts(shards [NShards]int) map[int]int {
	m := map[int]int{}
	for _, g := range shards {
		m[g]++
	}
	return m
}

func TestRebalanceWithoutGroups(t *testing.T) {
	var cur [NShards]int
	for i := range cur {
		cur[i] = 5
	}
	if got := Rebalance(cur, map[int][]string{}); got != ([NShards]int{}) {
		t.Fatalf("expected every shard unassigned, got %v", got)
	}
}

func TestRebalanceSingleGroupOwnsEverything(t *testing.T) {
	got := Rebalance([NShards]int{}, groupsOf(7))
	for s, g := range got {
		if g != 7 {
			t.Fatalf("shard %d assigned to %d", s, g)
		}
	}
}

func TestRebalanceIsEvenAndComplete(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for iter := 0; iter < 2000; iter++ {
		n := 1 + rng.Intn(10)
		groups := map[int][]string{}
		for len(groups) < n {
			groups[1+rng.Intn(50)] = []string{"s"}
		}
		var cur [NShards]int
		for i := range cur {
			cur[i] = rng.Intn(60) // may reference groups that no longer exist, or 0
		}
		got := Rebalance(cur, groups)

		for s, g := range got {
			if _, ok := groups[g]; !ok {
				t.Fatalf("shard %d assigned to non-existent group %d", s, g)
			}
		}
		c := counts(got)
		min, max := NShards, 0
		for g := range groups {
			if c[g] < min {
				min = c[g]
			}
			if c[g] > max {
				max = c[g]
			}
		}
		if max-min > 1 {
			t.Fatalf("unbalanced: groups=%v result=%v counts=%v", groups, got, c)
		}
	}
}

func TestRebalanceIsDeterministic(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	for iter := 0; iter < 300; iter++ {
		groups := groupsOf(3, 9, 12, 20, 21)
		var cur [NShards]int
		for i := range cur {
			cur[i] = rng.Intn(25)
		}
		first := Rebalance(cur, groups)
		for k := 0; k < 20; k++ { // map iteration order differs between runs
			if again := Rebalance(cur, groups); !reflect.DeepEqual(first, again) {
				t.Fatalf("non-deterministic result: %v vs %v", first, again)
			}
		}
	}
}

func TestRebalanceLeavesBalancedAssignmentAlone(t *testing.T) {
	groups := groupsOf(1, 2, 3, 4)
	balanced := Rebalance([NShards]int{}, groups)
	if again := Rebalance(balanced, groups); again != balanced {
		t.Fatalf("a balanced assignment was changed: %v -> %v", balanced, again)
	}
}

// Adding a group must only move shards onto the new group.
func TestRebalanceJoinMovesMinimum(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	for iter := 0; iter < 500; iter++ {
		n := 1 + rng.Intn(6)
		groups := map[int][]string{}
		for len(groups) < n {
			groups[1+rng.Intn(100)] = []string{"s"}
		}
		before := Rebalance([NShards]int{}, groups)

		newGID := 200
		groups[newGID] = []string{"s"}
		after := Rebalance(before, groups)

		moved := 0
		for s := range after {
			if after[s] != before[s] {
				moved++
				if after[s] != newGID {
					t.Fatalf("shard %d moved between old groups (%d -> %d)", s, before[s], after[s])
				}
			}
		}
		if want := counts(after)[newGID]; moved != want {
			t.Fatalf("moved %d shards but new group got %d", moved, want)
		}
	}
}

// Removing a group must only move that group's shards.
func TestRebalanceLeaveMovesMinimum(t *testing.T) {
	rng := rand.New(rand.NewSource(4))
	for iter := 0; iter < 500; iter++ {
		n := 2 + rng.Intn(6)
		groups := map[int][]string{}
		for len(groups) < n {
			groups[1+rng.Intn(100)] = []string{"s"}
		}
		before := Rebalance([NShards]int{}, groups)
		gids := make([]int, 0, n)
		for g := range groups {
			gids = append(gids, g)
		}
		sort.Ints(gids)
		leaver := gids[rng.Intn(len(gids))]
		delete(groups, leaver)
		after := Rebalance(before, groups)
		for s := range after {
			if before[s] != leaver && after[s] != before[s] {
				t.Fatalf("shard %d moved (%d -> %d) although its group stayed", s, before[s], after[s])
			}
		}
	}
}
