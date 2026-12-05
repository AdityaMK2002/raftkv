package raft_test

import (
	"sync"
	"testing"
	"time"

	"github.com/your-username/raftkv/internal/raft"
	"github.com/your-username/raftkv/internal/storage"
	"github.com/your-username/raftkv/internal/transport"
)

// The tests in this file drive a single Raft node through its RPC handlers
// directly, with no network and no timers (its election timeout is an hour), so
// each rule of the protocol can be checked in isolation.

type deadPeer struct{}

func (deadPeer) Call(string, any, any) error { return transport.ErrUnreachable }

type unit struct {
	t     *testing.T
	rf    *raft.Raft
	store *storage.Memory

	mu   sync.Mutex
	msgs []raft.ApplyMsg
	stop chan struct{}
}

func newUnit(t *testing.T, store *storage.Memory) *unit {
	t.Helper()
	u := &unit{t: t, store: store, stop: make(chan struct{})}
	ch := make(chan raft.ApplyMsg)
	peers := []transport.Client{deadPeer{}, deadPeer{}, deadPeer{}}
	u.rf = raft.New(raft.Config{ElectionTimeoutMin: time.Hour, ElectionTimeoutMax: 2 * time.Hour}, 0, peers, store, ch)
	go func() {
		for {
			select {
			case m := <-ch:
				u.mu.Lock()
				u.msgs = append(u.msgs, m)
				u.mu.Unlock()
			case <-u.stop:
				return
			}
		}
	}()
	t.Cleanup(u.kill)
	return u
}

func (u *unit) kill() {
	u.rf.Kill()
	select {
	case <-u.stop:
	default:
		close(u.stop)
	}
}

// restart simulates a crash: a new node is built from a copy of the storage.
func (u *unit) restart() *unit {
	u.kill()
	return newUnit(u.t, u.store.Clone())
}

func (u *unit) applied() []raft.ApplyMsg {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]raft.ApplyMsg(nil), u.msgs...)
}

func (u *unit) waitApplied(n int) []raft.ApplyMsg {
	u.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if m := u.applied(); len(m) >= n {
			return m
		}
		if time.Now().After(deadline) {
			u.t.Fatalf("only %d messages applied, wanted %d", len(u.applied()), n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (u *unit) vote(term, cand, lastIndex, lastTerm int, pre bool) raft.RequestVoteReply {
	var r raft.RequestVoteReply
	u.rf.RequestVote(&raft.RequestVoteArgs{Term: term, CandidateID: cand, LastLogIndex: lastIndex, LastLogTerm: lastTerm, PreVote: pre}, &r)
	return r
}

func (u *unit) append(term, prevIndex, prevTerm, commit int, entries ...raft.LogEntry) raft.AppendEntriesReply {
	var r raft.AppendEntriesReply
	u.rf.AppendEntries(&raft.AppendEntriesArgs{Term: term, LeaderID: 1, PrevLogIndex: prevIndex, PrevLogTerm: prevTerm, Entries: entries, LeaderCommit: commit}, &r)
	return r
}

func e(term int, cmd string) raft.LogEntry { return raft.LogEntry{Term: term, Command: []byte(cmd)} }

func (u *unit) term() int { return u.rf.Status().Term }

func TestVoteGrantedOncePerTerm(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	if r := u.vote(1, 1, 0, 0, false); !r.VoteGranted || r.Term != 1 {
		t.Fatalf("first candidate should get the vote: %+v", r)
	}
	if r := u.vote(1, 2, 0, 0, false); r.VoteGranted {
		t.Fatal("a second candidate in the same term must be refused")
	}
	if r := u.vote(1, 1, 0, 0, false); !r.VoteGranted {
		t.Fatal("a retransmitted request from the same candidate must still be granted")
	}
	if r := u.vote(2, 2, 0, 0, false); !r.VoteGranted {
		t.Fatal("a new term resets the vote")
	}
}

func TestVoteAndTermSurviveRestart(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	if r := u.vote(5, 1, 0, 0, false); !r.VoteGranted {
		t.Fatal("vote not granted")
	}
	u = u.restart()
	if got := u.term(); got != 5 {
		t.Fatalf("term after restart = %d, want 5", got)
	}
	if r := u.vote(5, 2, 0, 0, false); r.VoteGranted {
		t.Fatal("a restarted node voted twice in the same term")
	}
	if r := u.vote(5, 1, 0, 0, false); !r.VoteGranted {
		t.Fatal("the original candidate should still get the vote")
	}
}

// The vote itself, not just the term, must reach disk. Here the term is already
// durable, so the only thing the vote RPC changes is votedFor.
func TestVoteWithinKnownTermIsPersisted(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	u.append(5, 0, 0, 0) // makes term 5 durable
	if r := u.vote(5, 1, 0, 0, false); !r.VoteGranted {
		t.Fatal("vote not granted")
	}
	u = u.restart()
	if r := u.vote(5, 2, 0, 0, false); r.VoteGranted {
		t.Fatal("the vote was not persisted: a restarted node voted for a second candidate in the same term")
	}
}

// fakeFollower is a scripted peer that lets a test control exactly which log
// entries a leader manages to replicate.
type fakeFollower struct {
	mu            sync.Mutex
	have          int  // entries 1..have match the leader's log
	acceptNewTerm bool // whether it accepts entries from term >= 2
	vote          bool
}

func (f *fakeFollower) allowNewTerm() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acceptNewTerm = true
}

func (f *fakeFollower) Call(method string, args, reply any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch method {
	case raft.MethodRequestVote:
		a := args.(*raft.RequestVoteArgs)
		*(reply.(*raft.RequestVoteReply)) = raft.RequestVoteReply{Term: a.Term, VoteGranted: f.vote}
		return nil
	case raft.MethodAppendEntries:
		a := args.(*raft.AppendEntriesArgs)
		r := reply.(*raft.AppendEntriesReply)
		r.Term, r.ConflictTerm = a.Term, -1
		if a.PrevLogIndex > f.have {
			r.ConflictIndex = f.have + 1
			return nil
		}
		for _, e := range a.Entries {
			if e.Term >= 2 && !f.acceptNewTerm {
				return transport.ErrUnreachable
			}
		}
		if n := a.PrevLogIndex + len(a.Entries); n > f.have {
			f.have = n
		}
		r.Success = true
		return nil
	}
	return transport.ErrUnreachable
}

// Raft paper, section 5.4.2 / Figure 8: a leader must not mark an entry from a
// previous term committed merely because it is stored on a majority. Only an
// entry from the leader's own term can be committed by counting replicas; older
// entries then become committed indirectly.
func TestLeaderDoesNotCommitOldTermEntryByCounting(t *testing.T) {
	store := storage.NewMemory()
	f1 := &fakeFollower{vote: true}
	peers := []transport.Client{deadPeer{}, f1, deadPeer{}}
	ch := make(chan raft.ApplyMsg, 16)
	rf := raft.New(raft.Config{
		ElectionTimeoutMin: 60 * time.Millisecond, ElectionTimeoutMax: 90 * time.Millisecond,
		HeartbeatInterval: 10 * time.Millisecond, MaxEntriesPerAppend: 1, DisablePreVote: true,
	}, 0, peers, store, ch)
	defer rf.Kill()

	// A previous leader (term 1) left one entry in this node's log.
	var r raft.AppendEntriesReply
	rf.AppendEntries(&raft.AppendEntriesArgs{Term: 1, LeaderID: 1, Entries: []raft.LogEntry{e(1, "old")}}, &r)
	if !r.Success {
		t.Fatalf("setup append failed: %+v", r)
	}

	// The node wins the term-2 election. The scripted follower stores the old
	// entry (so it is on a majority) but cannot receive anything from term 2.
	deadline := time.Now().Add(3 * time.Second)
	for {
		if term, leader := rf.GetState(); leader && term == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("node never became leader: %+v", rf.Status())
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(400 * time.Millisecond)
	f1.mu.Lock()
	replicated := f1.have
	f1.mu.Unlock()
	if replicated != 1 {
		t.Fatalf("test setup is off: follower holds %d entries, want exactly the old one", replicated)
	}
	if st := rf.Status(); st.CommitIndex != 0 {
		t.Fatalf("leader committed index %d, an entry from term 1 that was only counted on a majority (Figure 8)", st.CommitIndex)
	}

	// Once the term-2 no-op reaches a majority, both entries commit together.
	f1.allowNewTerm()
	deadline = time.Now().Add(3 * time.Second)
	for rf.Status().CommitIndex < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("commit never advanced after the no-op replicated: %+v", rf.Status())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestStaleTermsAreRejected(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	u.vote(5, 1, 0, 0, false)
	if r := u.vote(3, 2, 0, 0, false); r.VoteGranted || r.Term != 5 {
		t.Fatalf("stale vote request: %+v", r)
	}
	if r := u.append(3, 0, 0, 0, e(3, "x")); r.Success || r.Term != 5 {
		t.Fatalf("stale AppendEntries: %+v", r)
	}
	if st := u.rf.Status(); st.LastLogIndex != 0 {
		t.Fatalf("a stale leader's entry was stored: %+v", st)
	}
}

func TestHigherTermInRequestAdvancesTerm(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	u.append(7, 0, 0, 0)
	if u.term() != 7 {
		t.Fatalf("term = %d, want 7", u.term())
	}
	if r := u.vote(9, 1, 0, 0, false); r.Term != 9 {
		t.Fatalf("reply term %d", r.Term)
	}
}

// Election restriction (Raft paper, section 5.4.1): never vote for a candidate
// whose log is less up to date than ours.
func TestVoteDeniedToCandidateWithStaleLog(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	u.append(2, 0, 0, 0, e(1, "a"), e(2, "b"), e(2, "c")) // our log: terms 1,2,2

	cases := []struct {
		name            string
		lastIdx, lastTm int
		want            bool
	}{
		{"older last term, longer log", 10, 1, false},
		{"same last term, shorter log", 2, 2, false},
		{"same last term, same length", 3, 2, true},
		{"same last term, longer log", 4, 2, true},
		{"newer last term, shorter log", 1, 3, true},
	}
	for i, c := range cases {
		term := 10 + i // fresh term each time so previous votes do not interfere
		if r := u.vote(term, 2, c.lastIdx, c.lastTm, false); r.VoteGranted != c.want {
			t.Errorf("%s: granted=%v, want %v", c.name, r.VoteGranted, c.want)
		}
	}
}

func TestPreVoteChangesNoState(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	before := u.rf.Status()
	if r := u.vote(5, 1, 0, 0, true); !r.VoteGranted {
		t.Fatal("a node that has not heard from a leader should grant a pre-vote")
	}
	if after := u.rf.Status(); after.Term != before.Term {
		t.Fatalf("pre-vote changed the term from %d to %d", before.Term, after.Term)
	}
	// And it did not consume the real vote.
	if r := u.vote(1, 2, 0, 0, false); !r.VoteGranted {
		t.Fatal("pre-vote must not use up the node's vote")
	}
}

func TestPreVoteDeniedWhileLeaderIsAlive(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	u.append(1, 0, 0, 0) // heartbeat from a leader
	if r := u.vote(2, 2, 0, 0, true); r.VoteGranted {
		t.Fatal("pre-vote granted although a leader was heard from moments ago")
	}
	if r := u.vote(1, 2, 0, 0, true); r.VoteGranted {
		t.Fatal("pre-vote for a term that is not newer must be refused")
	}
}

func TestPreVoteStillChecksLogFreshness(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	u.append(3, 0, 0, 0, e(3, "x"))
	// A restart forgets that a leader was recently heard from but keeps the log,
	// so the only remaining reason to refuse is the candidate's stale log.
	u = u.restart()
	if r := u.vote(9, 2, 0, 0, true); r.VoteGranted {
		t.Fatal("pre-vote granted to a candidate with an empty log")
	}
	if r := u.vote(9, 2, 1, 3, true); !r.VoteGranted {
		t.Fatal("pre-vote refused to a candidate whose log is up to date")
	}
}

func TestAppendEntriesLogTooShort(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	u.append(1, 0, 0, 0, e(1, "a"), e(1, "b"))
	r := u.append(1, 5, 1, 0, e(1, "z"))
	if r.Success || r.ConflictTerm != -1 || r.ConflictIndex != 3 {
		t.Fatalf("expected a 'log too short' hint at index 3, got %+v", r)
	}
}

func TestAppendEntriesTermConflictHint(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	// Follower log: index 1..5 with terms 1,1,2,2,2
	u.append(2, 0, 0, 0, e(1, "a"), e(1, "b"), e(2, "c"), e(2, "d"), e(2, "e"))
	// The leader believes index 5 has term 3.
	r := u.append(3, 5, 3, 0, e(3, "z"))
	if r.Success || r.ConflictTerm != 2 || r.ConflictIndex != 3 {
		t.Fatalf("expected conflict term 2 starting at index 3, got %+v", r)
	}
}

func TestAppendEntriesTruncatesOnlyConflictingSuffix(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	u.append(1, 0, 0, 0, e(1, "a"), e(1, "b"), e(1, "c"), e(1, "d"), e(1, "e"))
	if st := u.rf.Status(); st.LastLogIndex != 5 {
		t.Fatalf("setup failed: %+v", st)
	}

	// An old, delayed duplicate carrying a prefix must not delete later entries.
	if r := u.append(1, 0, 0, 0, e(1, "a"), e(1, "b")); !r.Success {
		t.Fatalf("duplicate rejected: %+v", r)
	}
	if st := u.rf.Status(); st.LastLogIndex != 5 {
		t.Fatalf("a stale duplicate shortened the log to %d", st.LastLogIndex)
	}

	// A genuinely conflicting entry at index 4 truncates from there.
	if r := u.append(2, 3, 1, 0, e(2, "X")); !r.Success {
		t.Fatalf("conflicting entry rejected: %+v", r)
	}
	if st := u.rf.Status(); st.LastLogIndex != 4 {
		t.Fatalf("log should now end at index 4, has %d", st.LastLogIndex)
	}
}

func TestCommitIndexNeverPassesLastNewEntry(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	u.append(1, 0, 0, 0, e(1, "a"), e(1, "b"), e(1, "c"), e(1, "d"))
	// The leader says "commit 100", but this RPC only vouches for entries up to 2.
	if r := u.append(1, 0, 0, 100, e(1, "a"), e(1, "b")); !r.Success {
		t.Fatalf("rejected: %+v", r)
	}
	if st := u.rf.Status(); st.CommitIndex != 2 {
		t.Fatalf("commit index %d; entries 3 and 4 are not known to match the leader yet", st.CommitIndex)
	}
	msgs := u.waitApplied(2)
	if len(msgs) != 2 || string(msgs[0].Command) != "a" || string(msgs[1].Command) != "b" {
		t.Fatalf("applied %+v", msgs)
	}
	time.Sleep(50 * time.Millisecond)
	if n := len(u.applied()); n != 2 {
		t.Fatalf("%d entries applied, expected exactly 2", n)
	}
}

func TestAppliedEntriesAreDeliveredInOrderExactlyOnce(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	for i := 0; i < 20; i++ {
		prevTerm := 1
		if i == 0 {
			prevTerm = 0 // index 0 is the sentinel
		}
		u.append(1, i, prevTerm, i+1, e(1, string(rune('a'+i))))
	}
	msgs := u.waitApplied(20)
	for i, m := range msgs {
		if !m.CommandValid || m.CommandIndex != i+1 || string(m.Command) != string(rune('a'+i)) {
			t.Fatalf("message %d out of order or wrong: %+v", i, m)
		}
	}
}

func TestStartRefusedOnFollower(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	if _, _, ok := u.rf.Start([]byte("x")); ok {
		t.Fatal("a follower accepted a command")
	}
}

func TestLogSurvivesRestart(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	u.append(2, 0, 0, 0, e(1, "a"), e(2, "b"), e(2, "c"))
	u = u.restart()
	st := u.rf.Status()
	if st.LastLogIndex != 3 || st.Term != 2 {
		t.Fatalf("after restart: %+v", st)
	}
	// The recovered log must still enforce the consistency check.
	if r := u.append(2, 3, 2, 0, e(2, "d")); !r.Success {
		t.Fatalf("append on recovered log rejected: %+v", r)
	}
	if r := u.append(2, 3, 1, 0); r.Success {
		t.Fatal("recovered log accepted a wrong prev term")
	}
}

func TestSingleNodeLeaderAppendsNoOp(t *testing.T) {
	store := storage.NewMemory()
	ch := make(chan raft.ApplyMsg, 16)
	rf := raft.New(raft.Config{ElectionTimeoutMin: 20 * time.Millisecond, ElectionTimeoutMax: 40 * time.Millisecond},
		0, []transport.Client{deadPeer{}}, store, ch)
	defer rf.Kill()

	var first raft.ApplyMsg
	select {
	case first = <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("a single node never became leader")
	}
	if !first.CommandValid || first.CommandIndex != 1 || len(first.Command) != 0 {
		t.Fatalf("the first committed entry of a term must be a no-op, got %+v", first)
	}
	idx, term, ok := rf.Start([]byte("real"))
	if !ok || idx != 2 || term != 1 {
		t.Fatalf("Start = (%d, %d, %v)", idx, term, ok)
	}
	select {
	case m := <-ch:
		if string(m.Command) != "real" || m.CommandIndex != 2 {
			t.Fatalf("unexpected %+v", m)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("single-node commit never happened")
	}
}

func TestInstallSnapshotKeepsConsistentSuffix(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	u.append(1, 0, 0, 0, e(1, "a"), e(1, "b"), e(1, "c"), e(1, "d"), e(1, "e"))

	var r raft.InstallSnapshotReply
	u.rf.InstallSnapshot(&raft.InstallSnapshotArgs{Term: 1, LeaderID: 1, LastIncludedIndex: 3, LastIncludedTerm: 1, Data: []byte("snap3")}, &r)

	st := u.rf.Status()
	if st.SnapshotIndex != 3 || st.LastLogIndex != 5 || st.CommitIndex != 3 {
		t.Fatalf("expected snapshot@3 with entries 4..5 kept, got %+v", st)
	}
	msgs := u.waitApplied(1)
	if !msgs[0].SnapshotValid || msgs[0].SnapshotIndex != 3 || string(msgs[0].Snapshot) != "snap3" {
		t.Fatalf("snapshot not delivered: %+v", msgs[0])
	}
	if string(u.store.ReadSnapshot()) != "snap3" {
		t.Fatal("snapshot was not persisted")
	}
	// Replication continues on top of the snapshot boundary.
	if r := u.append(1, 5, 1, 5, e(1, "f")); !r.Success {
		t.Fatalf("append after snapshot rejected: %+v", r)
	}
	// Entries before the snapshot are skipped, not rejected.
	if r := u.append(1, 1, 1, 0, e(1, "b"), e(1, "c"), e(1, "d")); !r.Success {
		t.Fatalf("overlapping append rejected: %+v", r)
	}
}

func TestInstallSnapshotBeyondLogDiscardsLog(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	u.append(1, 0, 0, 0, e(1, "a"), e(1, "b"))
	var r raft.InstallSnapshotReply
	u.rf.InstallSnapshot(&raft.InstallSnapshotArgs{Term: 2, LeaderID: 1, LastIncludedIndex: 10, LastIncludedTerm: 2, Data: []byte("big")}, &r)
	st := u.rf.Status()
	if st.SnapshotIndex != 10 || st.LastLogIndex != 10 || st.LogLength != 0 {
		t.Fatalf("log should be empty at the snapshot boundary: %+v", st)
	}
	if ok := u.append(2, 10, 2, 11, e(2, "k")); !ok.Success {
		t.Fatalf("append at snapshot boundary rejected: %+v", ok)
	}
}

func TestStaleSnapshotIsIgnored(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	u.append(1, 0, 0, 4, e(1, "a"), e(1, "b"), e(1, "c"), e(1, "d"))
	u.waitApplied(4)
	var r raft.InstallSnapshotReply
	u.rf.InstallSnapshot(&raft.InstallSnapshotArgs{Term: 1, LeaderID: 1, LastIncludedIndex: 2, LastIncludedTerm: 1, Data: []byte("old")}, &r)
	if st := u.rf.Status(); st.SnapshotIndex != 0 {
		t.Fatalf("an out-of-date snapshot was installed: %+v", st)
	}
	time.Sleep(30 * time.Millisecond)
	if n := len(u.applied()); n != 4 {
		t.Fatalf("stale snapshot was delivered to the application (%d messages)", n)
	}
}

func TestApplicationSnapshotTrimsLogAndPersists(t *testing.T) {
	u := newUnit(t, storage.NewMemory())
	u.append(1, 0, 0, 5, e(1, "a"), e(1, "b"), e(1, "c"), e(1, "d"), e(1, "e"), e(1, "f"))
	u.waitApplied(5)

	u.rf.Snapshot(3, []byte("app-state-3"))
	st := u.rf.Status()
	if st.SnapshotIndex != 3 || st.LogLength != 3 || st.LastLogIndex != 6 {
		t.Fatalf("after Snapshot(3): %+v", st)
	}
	u.rf.Snapshot(2, []byte("older"))  // already compacted: ignored
	u.rf.Snapshot(6, []byte("future")) // beyond commit index: ignored
	if st := u.rf.Status(); st.SnapshotIndex != 3 {
		t.Fatalf("invalid Snapshot calls were honoured: %+v", st)
	}

	u = u.restart()
	st = u.rf.Status()
	if st.SnapshotIndex != 3 || st.LastLogIndex != 6 || st.CommitIndex != 3 {
		t.Fatalf("after restart: %+v", st)
	}
	if string(u.store.ReadSnapshot()) != "app-state-3" {
		t.Fatalf("snapshot not recovered: %q", u.store.ReadSnapshot())
	}
}
