package raft_test

import (
	"fmt"
	"math/rand"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/your-username/raftkv/internal/raft"
)

const electionTimeout = 400 * time.Millisecond // upper bound of the default range

func rnd() string { return strconv.Itoa(rand.Int()) }

func (h *harness) isUp(i int) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.rafts[i] != nil
}

func (h *harness) tryStart(i int, cmd string) (index, term int, ok bool) {
	h.mu.Lock()
	rf := h.rafts[i]
	h.mu.Unlock()
	if rf == nil {
		return -1, -1, false
	}
	return rf.Start([]byte(cmd))
}

// --- leader election ---------------------------------------------------------

func TestInitialElection(t *testing.T) {
	h := newHarness(t, 3, false, 0)

	h.checkOneLeader()
	time.Sleep(50 * time.Millisecond)
	term1 := h.checkTerms()
	if term1 < 1 {
		t.Fatalf("term is %d, but should be at least 1", term1)
	}

	// With no failures the term must stay put: nobody should start elections
	// while the leader is heartbeating.
	time.Sleep(2 * electionTimeout)
	if term2 := h.checkTerms(); term1 != term2 {
		t.Errorf("term changed from %d to %d with no failures", term1, term2)
	}
	h.checkOneLeader()
}

func TestSingleNodeCluster(t *testing.T) {
	h := newHarness(t, 1, false, 0)
	if l := h.checkOneLeader(); l != 0 {
		t.Fatalf("unexpected leader %d", l)
	}
	for i := 0; i < 5; i++ {
		h.one(rnd(), 1, false)
	}
	h.restart(0)
	h.checkOneLeader()
	h.one(rnd(), 1, true)
}

func TestReElection(t *testing.T) {
	h := newHarness(t, 3, false, 0)

	leader1 := h.checkOneLeader()

	// A failed leader is replaced.
	h.disconnect(leader1)
	h.checkOneLeader()

	// The old leader rejoins and must not disturb the new one.
	h.connect(leader1)
	leader2 := h.checkOneLeader()

	// Without a quorum there can be no leader.
	h.disconnect(leader2)
	h.disconnect((leader2 + 1) % 3)
	time.Sleep(2 * electionTimeout)
	h.checkNoLeader()

	// A quorum is restored.
	h.connect((leader2 + 1) % 3)
	h.checkOneLeader()

	// The old leader rejoins last.
	h.connect(leader2)
	h.checkOneLeader()
}

func TestManyElections(t *testing.T) {
	h := newHarness(t, 7, false, 0)
	h.checkOneLeader()

	iters := 10
	if testing.Short() {
		iters = 4
	}
	for ii := 0; ii < iters; ii++ {
		i1, i2, i3 := rand.Intn(7), rand.Intn(7), rand.Intn(7)
		h.disconnect(i1)
		h.disconnect(i2)
		h.disconnect(i3)
		h.checkOneLeader() // either the old leader survived or a new one is elected
		h.connect(i1)
		h.connect(i2)
		h.connect(i3)
	}
	h.checkOneLeader()
}

// A node that is cut off keeps timing out. With pre-vote it never bumps its
// term, so when it comes back it cannot knock a healthy leader off its perch.
func TestPreVotePreventsDisruption(t *testing.T) {
	h := newHarness(t, 3, false, 0)
	leader := h.checkOneLeader()
	h.one(rnd(), 3, true)
	termBefore := h.checkTerms()

	victim := (leader + 1) % 3
	h.disconnect(victim)
	time.Sleep(5 * electionTimeout) // many election timeouts pass
	if term, _ := h.state(victim); term != termBefore {
		t.Fatalf("isolated node inflated its term from %d to %d despite pre-vote", termBefore, term)
	}
	h.one(rnd(), 2, true)

	h.connect(victim)
	time.Sleep(2 * electionTimeout)
	if got := h.leaderOf(); got != leader {
		t.Errorf("leadership moved from %d to %d after a node rejoined", leader, got)
	}
	if after := h.checkTerms(); after != termBefore {
		t.Errorf("term changed from %d to %d when an isolated node rejoined", termBefore, after)
	}
	h.one(rnd(), 3, true)
}

// Control experiment for the test above: without pre-vote the isolated node
// does inflate its term. This proves the test would notice a regression.
func TestWithoutPreVoteTermInflates(t *testing.T) {
	h := newHarnessCfg(t, 3, false, 0, raft.Config{DisablePreVote: true})
	leader := h.checkOneLeader()
	termBefore := h.checkTerms()
	victim := (leader + 1) % 3
	h.disconnect(victim)
	time.Sleep(3 * electionTimeout)
	if term, _ := h.state(victim); term <= termBefore {
		t.Fatalf("expected isolated node to inflate its term without pre-vote, still %d", term)
	}
}

// --- log replication ---------------------------------------------------------

func TestBasicAgree(t *testing.T) {
	h := newHarness(t, 3, false, 0)
	h.checkOneLeader()

	prev := 0
	for i := 1; i <= 5; i++ {
		idx := h.one(fmt.Sprintf("cmd-%d", i), 3, false)
		if idx <= prev {
			t.Fatalf("index %d did not advance past %d", idx, prev)
		}
		prev = idx
	}
}

func TestFollowerFailure(t *testing.T) {
	h := newHarness(t, 3, false, 0)
	h.one("101", 3, false)

	leader := h.checkOneLeader()
	h.disconnect((leader + 1) % 3)
	h.one("102", 2, false)
	time.Sleep(electionTimeout)
	h.one("103", 2, false)

	// Fail the other follower as well: the leader cannot commit alone.
	h.disconnect((leader + 2) % 3)
	idx, _, ok := h.tryStart(leader, "104")
	if !ok {
		t.Fatalf("leader rejected Start")
	}
	time.Sleep(2 * electionTimeout)
	if n, _ := h.nCommitted(idx); n > 0 {
		t.Fatalf("%d servers committed index %d without a majority", n, idx)
	}
}

func TestLeaderFailure(t *testing.T) {
	h := newHarness(t, 3, false, 0)
	h.one("101", 3, false)

	leader1 := h.checkOneLeader()
	h.disconnect(leader1)
	h.one("102", 2, true)
	h.one("103", 2, true)

	leader2 := h.checkOneLeader()
	h.disconnect(leader2)
	idx, _, _ := h.tryStart(leader2, "104")
	time.Sleep(2 * electionTimeout)
	if idx > 0 {
		if n, _ := h.nCommitted(idx); n > 0 {
			t.Fatalf("%d servers committed without a majority", n)
		}
	}
}

func TestFailAgree(t *testing.T) {
	h := newHarness(t, 3, false, 0)
	h.one("101", 3, false)

	leader := h.checkOneLeader()
	h.disconnect((leader + 1) % 3)
	h.one("102", 2, false)
	h.one("103", 2, false)
	time.Sleep(electionTimeout)
	h.one("104", 2, false)
	h.one("105", 2, false)

	// The returning follower must catch up on everything it missed.
	h.connect((leader + 1) % 3)
	h.one("106", 3, true)
	time.Sleep(electionTimeout)
	h.one("107", 3, true)
}

func TestFailNoAgree(t *testing.T) {
	h := newHarness(t, 5, false, 0)
	h.one("10", 5, false)

	leader := h.checkOneLeader()
	for i := 1; i <= 3; i++ {
		h.disconnect((leader + i) % 5)
	}
	idx, _, ok := h.tryStart(leader, "20")
	if !ok {
		t.Fatalf("leader rejected Start")
	}
	time.Sleep(2 * electionTimeout)
	if n, _ := h.nCommitted(idx); n > 0 {
		t.Fatalf("%d committed but no majority", n)
	}

	for i := 1; i <= 3; i++ {
		h.connect((leader + i) % 5)
	}
	leader2 := h.checkOneLeader()
	idx2, _, ok2 := h.tryStart(leader2, "30")
	if !ok2 {
		t.Fatalf("leader2 rejected Start")
	}
	h.one("1000", 5, true)
	if n, got := h.nCommitted(idx2); n > 0 && string(got) != "30" && string(got) != "1000" && string(got) != "20" {
		t.Fatalf("unexpected command %q at index %d", got, idx2)
	}
}

func TestConcurrentStarts(t *testing.T) {
	h := newHarness(t, 3, false, 0)
	leader := h.checkOneLeader()

	const n = 20
	idxs := make([]int, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			idx, _, ok := h.tryStart(leader, "c"+strconv.Itoa(i))
			if !ok {
				idx = -1
			}
			idxs[i] = idx
		}(i)
	}
	wg.Wait()

	seen := map[int]bool{}
	for i, idx := range idxs {
		if idx < 0 {
			t.Fatalf("leader %d rejected Start of command %d", leader, i)
		}
		if seen[idx] {
			t.Fatalf("two commands were assigned index %d", idx)
		}
		seen[idx] = true
	}
	deadline := time.Now().Add(5 * time.Second)
	for i, idx := range idxs {
		for {
			nd, got := h.nCommitted(idx)
			if nd == 3 {
				if want := "c" + strconv.Itoa(i); string(got) != want {
					t.Fatalf("index %d holds %q, want %q", idx, got, want)
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("command %d at index %d did not commit everywhere", i, idx)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

// A leader cut off from the cluster accepts commands that can never commit.
// When it rejoins, its conflicting entries must be discarded.
func TestRejoin(t *testing.T) {
	h := newHarness(t, 3, false, 0)
	h.one("101", 3, true)

	leader1 := h.checkOneLeader()
	h.disconnect(leader1)

	h.tryStart(leader1, "102")
	h.tryStart(leader1, "103")
	h.tryStart(leader1, "104")

	h.one("103", 2, true) // the new leader commits its own entries

	leader2 := h.checkOneLeader()
	h.disconnect(leader2)

	h.connect(leader1) // old leader returns while the new one is away
	h.one("104", 2, true)

	h.connect(leader2)
	h.one("105", 3, true)
}

// A follower with a long divergent suffix must be repaired quickly thanks to
// the conflict-term optimisation.
func TestBackup(t *testing.T) {
	h := newHarness(t, 5, false, 0)
	h.one(rnd(), 5, true)

	n := 40
	if testing.Short() {
		n = 15
	}

	leader1 := h.checkOneLeader()
	h.disconnect((leader1 + 2) % 5)
	h.disconnect((leader1 + 3) % 5)
	h.disconnect((leader1 + 4) % 5)
	for i := 0; i < n; i++ {
		h.tryStart(leader1, rnd()) // uncommitted: only two nodes can hear it
	}
	time.Sleep(electionTimeout / 2)

	h.disconnect(leader1)
	h.disconnect((leader1 + 1) % 5)
	h.connect((leader1 + 2) % 5)
	h.connect((leader1 + 3) % 5)
	h.connect((leader1 + 4) % 5)
	for i := 0; i < n; i++ {
		h.one(rnd(), 3, true)
	}

	leader2 := h.checkOneLeader()
	other := (leader1 + 2) % 5
	if leader2 == other {
		other = (leader2 + 1) % 5
	}
	h.disconnect(other)
	for i := 0; i < n; i++ {
		h.tryStart(leader2, rnd())
	}
	time.Sleep(electionTimeout / 2)

	for i := 0; i < 5; i++ {
		h.disconnect(i)
	}
	h.connect(leader1)
	h.connect((leader1 + 1) % 5)
	h.connect(other)
	for i := 0; i < n; i++ {
		h.one(rnd(), 3, true)
	}
	for i := 0; i < 5; i++ {
		h.connect(i)
	}
	h.one(rnd(), 5, true)
}

func TestRPCEfficiency(t *testing.T) {
	h := newHarness(t, 3, false, 0)
	h.checkOneLeader()
	time.Sleep(100 * time.Millisecond)
	before := h.net.CallCount()
	const cmds = 50
	for i := 0; i < cmds; i++ {
		h.one(rnd(), 3, false)
	}
	used := h.net.CallCount() - before
	// Heartbeats and batching dominate; a per-entry broadcast storm would be
	// far above this bound.
	if used > cmds*30 {
		t.Errorf("used %d RPCs for %d commands", used, cmds)
	}
}

// --- persistence -------------------------------------------------------------

func TestPersist1(t *testing.T) {
	h := newHarness(t, 3, false, 0)
	h.one("11", 3, true)

	for i := 0; i < 3; i++ {
		h.restart(i) // everybody crashes and comes back
	}
	h.one("12", 3, true)

	leader1 := h.checkOneLeader()
	h.restart(leader1)
	h.one("13", 3, true)

	leader2 := h.checkOneLeader()
	h.disconnect(leader2)
	h.one("14", 2, true)
	h.restart(leader2)
	h.one("15", 3, true)

	i3 := (h.checkOneLeader() + 1) % 3
	h.disconnect(i3)
	h.one("16", 2, true)
	h.restart(i3)
	h.one("17", 3, true)
}

func TestPersist2(t *testing.T) {
	h := newHarness(t, 5, false, 0)
	iters := 4
	if testing.Short() {
		iters = 2
	}
	index := 1
	for it := 0; it < iters; it++ {
		h.one(strconv.Itoa(10+index), 5, true)
		index++

		leader1 := h.checkOneLeader()
		h.disconnect((leader1 + 1) % 5)
		h.disconnect((leader1 + 2) % 5)

		h.one(strconv.Itoa(10+index), 3, true)
		index++

		h.disconnect(leader1 % 5)
		h.disconnect((leader1 + 3) % 5)
		h.disconnect((leader1 + 4) % 5)

		h.restart((leader1 + 1) % 5)
		h.restart((leader1 + 2) % 5)
		time.Sleep(electionTimeout)
		h.restart((leader1 + 3) % 5)

		h.one(strconv.Itoa(10+index), 3, true)
		index++

		h.connect(leader1 % 5)
		h.connect((leader1 + 4) % 5)
	}
	h.one("1000", 5, true)
}

// A node must remember its vote across a restart; otherwise it could vote for
// two different candidates in the same term and two leaders could emerge.
func TestPersist3(t *testing.T) {
	h := newHarness(t, 3, false, 0)
	h.one("101", 3, true)

	leader := h.checkOneLeader()
	h.disconnect((leader + 2) % 3)
	h.one("102", 2, true)

	h.crash(leader % 3)
	h.crash((leader + 1) % 3)
	h.connect((leader + 2) % 3)
	h.startServer(leader % 3)
	h.startServer((leader + 1) % 3)

	h.checkOneLeader()
	h.one("103", 2, true)
	h.connect((leader + 2) % 3)
	h.one("104", 3, true)
}

// The classic Figure 8 scenario from the Raft paper: a leader must not count
// replicas to commit an entry from an earlier term, or a later leader could
// overwrite an entry that was already considered committed.
func figure8(t *testing.T, unreliable bool, iterations int) {
	h := newHarness(t, 5, unreliable, 0)
	h.one(rnd(), 1, true)

	nup := 5
	for iter := 0; iter < iterations; iter++ {
		leader := -1
		for i := 0; i < 5; i++ {
			if _, _, ok := h.tryStart(i, rnd()); ok {
				leader = i
			}
		}
		if rand.Intn(1000) < 100 {
			time.Sleep(time.Duration(rand.Intn(int(electionTimeout/time.Millisecond)/2)) * time.Millisecond)
		} else {
			time.Sleep(time.Duration(rand.Intn(13)) * time.Millisecond)
		}
		if leader != -1 {
			h.crash(leader)
			nup--
		}
		if nup < 3 {
			if s := rand.Intn(5); !h.isUp(s) {
				h.restart(s)
				nup++
			}
		}
	}
	for i := 0; i < 5; i++ {
		if !h.isUp(i) {
			h.restart(i)
		}
	}
	h.one(rnd(), 5, true)
}

func TestFigure8(t *testing.T) {
	n := 300
	if testing.Short() {
		n = 100
	}
	figure8(t, false, n)
}

func TestFigure8Unreliable(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	figure8(t, true, 300)
}

func TestUnreliableAgree(t *testing.T) {
	h := newHarness(t, 5, true, 0)
	var wg sync.WaitGroup
	iters := 30
	if testing.Short() {
		iters = 10
	}
	for it := 1; it < iters; it++ {
		for j := 0; j < 4; j++ {
			wg.Add(1)
			go func(it, j int) {
				defer wg.Done()
				h.one(fmt.Sprintf("%d-%d", it, j), 1, true)
			}(it, j)
		}
		h.one(fmt.Sprintf("%d-x", it), 1, true)
	}
	wg.Wait()
	h.net.SetReliable(true)
	h.one("final", 5, true)
}

func TestReorderedMessages(t *testing.T) {
	h := newHarness(t, 5, true, 0)
	h.net.SetLongReordering(true)
	iters := 15
	if testing.Short() {
		iters = 5
	}
	for it := 0; it < iters; it++ {
		h.one(rnd(), 1, true)
		if it%4 == 0 {
			h.disconnect(rand.Intn(5))
		}
		if it%4 == 2 {
			for i := 0; i < 5; i++ {
				h.connect(i)
			}
		}
	}
	for i := 0; i < 5; i++ {
		h.connect(i)
	}
	h.net.SetLongReordering(false)
	h.net.SetReliable(true)
	h.one("final", 5, true)
}

// --- snapshots ---------------------------------------------------------------

func TestSnapshotCompactsLog(t *testing.T) {
	h := newHarness(t, 3, false, 10)
	h.checkOneLeader()
	for i := 0; i < 35; i++ {
		h.one(rnd(), 3, true)
	}
	time.Sleep(200 * time.Millisecond)
	for i := 0; i < 3; i++ {
		st := h.status(i)
		if st.SnapshotIndex < 10 {
			t.Errorf("server %d: snapshot index %d, expected at least 10", i, st.SnapshotIndex)
		}
		if st.LogLength >= st.LastLogIndex {
			t.Errorf("server %d: log was not compacted (len %d, last index %d)", i, st.LogLength, st.LastLogIndex)
		}
		if h.snapshotSize(i) == 0 {
			t.Errorf("server %d: no snapshot persisted", i)
		}
	}
}

// A follower that missed so many entries that the leader has already compacted
// them must be brought up to date with InstallSnapshot.
func TestSnapshotInstallToLaggingFollower(t *testing.T) {
	h := newHarness(t, 3, false, 10)
	h.one(rnd(), 3, true)
	leader := h.checkOneLeader()
	lagger := (leader + 1) % 3

	h.disconnect(lagger)
	for i := 0; i < 45; i++ {
		h.one(rnd(), 2, true)
	}
	if st := h.status(leader); st.SnapshotIndex == 0 {
		t.Fatalf("leader never snapshotted: %+v", st)
	}

	h.connect(lagger)
	h.one(rnd(), 3, true)
	deadline := time.Now().Add(5 * time.Second)
	for h.status(lagger).SnapshotIndex == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("lagging follower never installed a snapshot: %+v", h.status(lagger))
		}
		time.Sleep(20 * time.Millisecond)
	}
	h.one(rnd(), 3, true)
}

func TestSnapshotSurvivesCrashes(t *testing.T) {
	h := newHarness(t, 3, false, 10)
	h.one(rnd(), 3, true)
	iters := 5
	if testing.Short() {
		iters = 2
	}
	for it := 0; it < iters; it++ {
		for i := 0; i < 13; i++ {
			h.one(rnd(), 3, true)
		}
		h.restart(rand.Intn(3))
		h.one(rnd(), 3, true)
		for i := 0; i < 3; i++ { // crash everyone: recovery must use snapshots
			h.restart(i)
		}
		h.one(rnd(), 3, true)
	}
}

func TestSnapshotUnreliable(t *testing.T) {
	h := newHarness(t, 3, true, 10)
	h.one(rnd(), 3, true)
	iters := 5
	if testing.Short() {
		iters = 2
	}
	for it := 0; it < iters; it++ {
		victim := (h.checkOneLeader() + 1) % 3
		if it%2 == 0 {
			h.disconnect(victim)
			for i := 0; i < 15; i++ {
				h.one(rnd(), 2, true)
			}
			h.connect(victim)
		} else {
			h.crash(victim)
			for i := 0; i < 15; i++ {
				h.one(rnd(), 2, true)
			}
			h.startServer(victim)
		}
		h.one(rnd(), 3, true)
	}
	h.net.SetReliable(true)
	h.one("final", 3, true)
}
