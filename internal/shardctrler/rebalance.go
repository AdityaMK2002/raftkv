package shardctrler

import "sort"

// Rebalance computes a new shard assignment for the given set of groups.
//
// It guarantees that
//   - every shard is assigned to a group that exists (or to 0 if there are no
//     groups at all),
//   - the load is as even as possible: group sizes differ by at most one,
//   - as few shards as possible move: only shards that belong to removed groups
//     or that exceed their owner's fair share are reassigned, and
//   - the result is a pure function of its inputs. Every replica of the
//     controller must compute exactly the same configuration, so nothing here
//     may depend on Go's randomised map iteration order.
func Rebalance(current [NShards]int, groups map[int][]string) [NShards]int {
	var out [NShards]int
	if len(groups) == 0 {
		return out
	}
	gids := make([]int, 0, len(groups))
	for gid := range groups {
		gids = append(gids, gid)
	}
	sort.Ints(gids)

	owned := make(map[int][]int, len(gids))
	var free []int
	for s := 0; s < NShards; s++ {
		if _, ok := groups[current[s]]; ok && current[s] != 0 {
			owned[current[s]] = append(owned[current[s]], s)
		} else {
			free = append(free, s) // unassigned, or owned by a group that left
		}
	}

	// Groups that already hold more shards get the "+1" remainder slots first,
	// which minimises movement. Ties break on group id.
	byLoad := append([]int(nil), gids...)
	sort.SliceStable(byLoad, func(i, j int) bool {
		li, lj := len(owned[byLoad[i]]), len(owned[byLoad[j]])
		if li != lj {
			return li > lj
		}
		return byLoad[i] < byLoad[j]
	})
	target := make(map[int]int, len(gids))
	base, extra := NShards/len(gids), NShards%len(gids)
	for i, gid := range byLoad {
		target[gid] = base
		if i < extra {
			target[gid]++
		}
	}

	// Take surplus shards away from overloaded groups (highest shard first).
	for _, gid := range gids {
		for len(owned[gid]) > target[gid] {
			n := len(owned[gid])
			free = append(free, owned[gid][n-1])
			owned[gid] = owned[gid][:n-1]
		}
	}
	sort.Ints(free)

	// Hand free shards to underloaded groups in group-id order.
	for _, gid := range gids {
		for len(owned[gid]) < target[gid] {
			owned[gid] = append(owned[gid], free[0])
			free = free[1:]
		}
	}

	for gid, shards := range owned {
		for _, s := range shards {
			out[s] = gid
		}
	}
	return out
}
