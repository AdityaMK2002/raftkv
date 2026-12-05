package raft

import (
	"sort"
	"time"
)

// afterAppendLocked is called by the leader after its own log grew.
func (rf *Raft) afterAppendLocked() {
	if len(rf.peers) == 1 {
		rf.advanceCommitLocked()
		return
	}
	for p := range rf.peers {
		if p != rf.me {
			select {
			case rf.kick[p] <- struct{}{}:
			default:
			}
		}
	}
}

// replicator is the per-peer goroutine of a leader. It keeps at most one RPC
// in flight to its peer, which keeps reply handling simple, and wakes up
// either when new entries are available (kick) or when a heartbeat is due.
func (rf *Raft) replicator(peer int) {
	hb := time.NewTicker(rf.cfg.HeartbeatInterval)
	defer hb.Stop()
	for {
		select {
		case <-rf.done:
			return
		case <-rf.kick[peer]:
		case <-hb.C:
		}
		for rf.replicateOnce(peer) {
		}
	}
}

// replicateOnce performs one AppendEntries or InstallSnapshot exchange with
// peer. It reports whether another exchange should follow immediately.
func (rf *Raft) replicateOnce(peer int) bool {
	rf.mu.Lock()
	if rf.killed() || rf.role != Leader {
		rf.mu.Unlock()
		return false
	}
	if rf.nextIndex[peer] <= rf.snapIndex {
		return rf.sendSnapshotLocked(peer) // releases rf.mu
	}
	return rf.sendAppendLocked(peer) // releases rf.mu
}

func (rf *Raft) sendAppendLocked(peer int) bool {
	next := rf.nextIndex[peer]
	args := &AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderID:     rf.me,
		PrevLogIndex: next - 1,
		PrevLogTerm:  rf.termAtLocked(next - 1),
		LeaderCommit: rf.commitIndex,
	}
	if last := rf.lastIndexLocked(); next <= last {
		end := last
		if end-next+1 > rf.cfg.MaxEntriesPerAppend {
			end = next + rf.cfg.MaxEntriesPerAppend - 1
		}
		args.Entries = make([]LogEntry, end-next+1)
		copy(args.Entries, rf.entries[next-rf.snapIndex:end-rf.snapIndex+1])
	}
	rf.mu.Unlock()

	var reply AppendEntriesReply
	if err := rf.peers[peer].Call(MethodAppendEntries, args, &reply); err != nil {
		return false
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	defer rf.persistIfDirtyLocked()
	if rf.killed() {
		return false
	}
	if reply.Term > rf.currentTerm {
		rf.becomeFollowerLocked(reply.Term)
		return false
	}
	if rf.role != Leader || rf.currentTerm != args.Term {
		return false // leadership changed while the RPC was in flight
	}

	if reply.Success {
		if match := args.PrevLogIndex + len(args.Entries); match > rf.matchIndex[peer] {
			rf.matchIndex[peer] = match
		}
		rf.nextIndex[peer] = rf.matchIndex[peer] + 1
		rf.advanceCommitLocked()
		return rf.nextIndex[peer] <= rf.lastIndexLocked()
	}

	// Rejected: jump back past the whole conflicting term rather than one
	// entry at a time.
	next = reply.ConflictIndex
	if reply.ConflictTerm != -1 {
		if idx := rf.lastIndexOfTermLocked(reply.ConflictTerm); idx != -1 {
			next = idx + 1
		}
	}
	if next > args.PrevLogIndex { // always make progress
		next = args.PrevLogIndex
	}
	if next < rf.matchIndex[peer]+1 {
		next = rf.matchIndex[peer] + 1
	}
	if next < 1 {
		next = 1
	}
	rf.nextIndex[peer] = next
	return true
}

func (rf *Raft) sendSnapshotLocked(peer int) bool {
	args := &InstallSnapshotArgs{
		Term:              rf.currentTerm,
		LeaderID:          rf.me,
		LastIncludedIndex: rf.snapIndex,
		LastIncludedTerm:  rf.snapTerm,
		Data:              rf.snapshot, // immutable once stored
	}
	rf.mu.Unlock()

	var reply InstallSnapshotReply
	if err := rf.peers[peer].Call(MethodInstallSnapshot, args, &reply); err != nil {
		return false
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	defer rf.persistIfDirtyLocked()
	if rf.killed() {
		return false
	}
	if reply.Term > rf.currentTerm {
		rf.becomeFollowerLocked(reply.Term)
		return false
	}
	if rf.role != Leader || rf.currentTerm != args.Term {
		return false
	}
	if args.LastIncludedIndex > rf.matchIndex[peer] {
		rf.matchIndex[peer] = args.LastIncludedIndex
	}
	rf.nextIndex[peer] = rf.matchIndex[peer] + 1
	return rf.nextIndex[peer] <= rf.lastIndexLocked()
}

// advanceCommitLocked moves commitIndex forward to the highest index stored on
// a majority, provided that entry is from the current term (Raft paper,
// section 5.4.2: older entries are committed indirectly).
func (rf *Raft) advanceCommitLocked() {
	n := len(rf.peers)
	match := make([]int, n)
	copy(match, rf.matchIndex)
	match[rf.me] = rf.lastIndexLocked()
	sort.Ints(match)
	candidate := match[n-rf.majority()] // highest index present on a majority
	if candidate > rf.commitIndex && rf.termAtLocked(candidate) == rf.currentTerm {
		rf.commitIndex = candidate
		rf.applyCond.Broadcast()
	}
}

// AppendEntries is the follower side of log replication and heartbeats.
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	defer rf.persistIfDirtyLocked()
	if rf.killed() {
		return
	}

	reply.ConflictTerm = -1
	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return
	}
	rf.becomeFollowerLocked(args.Term)
	reply.Term = rf.currentTerm
	rf.leaderID = args.LeaderID
	rf.lastLeaderContact = time.Now()
	rf.resetElectionTimerLocked()

	if args.PrevLogIndex > rf.lastIndexLocked() {
		reply.ConflictIndex = rf.lastIndexLocked() + 1
		return
	}

	prevIndex, prevTerm, entries := args.PrevLogIndex, args.PrevLogTerm, args.Entries
	if prevIndex < rf.snapIndex {
		// The leader is resending entries our snapshot already covers. They are
		// committed, hence identical to ours; skip over them.
		skip := rf.snapIndex - prevIndex
		if skip >= len(entries) {
			entries = nil
		} else {
			entries = entries[skip:]
		}
		prevIndex, prevTerm = rf.snapIndex, rf.snapTerm
	}

	if got := rf.termAtLocked(prevIndex); got != prevTerm {
		reply.ConflictTerm = got
		ci := prevIndex
		for ci-1 > rf.snapIndex && rf.termAtLocked(ci-1) == got {
			ci--
		}
		reply.ConflictIndex = ci
		return
	}

	for i, e := range entries {
		idx := prevIndex + 1 + i
		if idx <= rf.lastIndexLocked() {
			if rf.termAtLocked(idx) == e.Term {
				continue // already have this entry
			}
			// Conflict: delete this entry and everything after it.
			rf.entries = rf.entries[:idx-rf.snapIndex]
		}
		rf.entries = append(rf.entries, entries[i:]...)
		rf.dirty = true
		break
	}

	if args.LeaderCommit > rf.commitIndex {
		lastNew := prevIndex + len(entries)
		newCommit := args.LeaderCommit
		if lastNew < newCommit {
			newCommit = lastNew
		}
		if newCommit > rf.commitIndex {
			rf.commitIndex = newCommit
			rf.applyCond.Broadcast()
		}
	}
	reply.Success = true
}
