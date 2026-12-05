package raft

import "time"

// Snapshot is called by the application when it has captured its state up to
// and including index. Raft discards the log prefix up to index and persists
// the snapshot together with the trimmed log. Calls with an index that is
// already compacted, or that is not yet committed, are ignored.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.killed() || index <= rf.snapIndex || index > rf.commitIndex {
		return
	}
	rf.trimLogLocked(index, rf.termAtLocked(index))
	rf.snapshot = cloneBytes(snapshot)
	rf.persistWithSnapshotLocked()
	rf.log.Debug("compacted log", "snapIndex", index, "remaining", len(rf.entries)-1)
}

// trimLogLocked drops every entry up to and including index, keeping any
// entries after it, and makes (index, term) the new snapshot boundary.
func (rf *Raft) trimLogLocked(index, term int) {
	kept := make([]LogEntry, 0, len(rf.entries))
	kept = append(kept, LogEntry{Term: term})
	if index < rf.lastIndexLocked() {
		kept = append(kept, rf.entries[index-rf.snapIndex+1:]...)
	}
	rf.entries = kept
	rf.snapIndex = index
	rf.snapTerm = term
}

// InstallSnapshot is the follower side of snapshot transfer. It is sent when
// the leader no longer has the log entries the follower needs.
func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	defer rf.persistIfDirtyLocked()
	if rf.killed() {
		return
	}

	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return
	}
	rf.becomeFollowerLocked(args.Term)
	reply.Term = rf.currentTerm
	rf.leaderID = args.LeaderID
	rf.lastLeaderContact = time.Now()
	rf.resetElectionTimerLocked()

	if args.LastIncludedIndex <= rf.commitIndex {
		return // we already have everything this snapshot covers
	}

	if args.LastIncludedIndex <= rf.lastIndexLocked() && rf.termAtLocked(args.LastIncludedIndex) == args.LastIncludedTerm {
		// The snapshot describes a prefix of our log: keep the entries after it.
		rf.trimLogLocked(args.LastIncludedIndex, args.LastIncludedTerm)
	} else {
		rf.entries = []LogEntry{{Term: args.LastIncludedTerm}}
		rf.snapIndex = args.LastIncludedIndex
		rf.snapTerm = args.LastIncludedTerm
	}
	rf.snapshot = cloneBytes(args.Data)
	rf.commitIndex = args.LastIncludedIndex
	rf.lastApplied = args.LastIncludedIndex
	rf.persistWithSnapshotLocked()

	// Hand the snapshot to the application. It supersedes any snapshot that was
	// queued but not yet delivered.
	rf.pendingSnapshot = &ApplyMsg{
		SnapshotValid: true,
		Snapshot:      rf.snapshot,
		SnapshotIndex: args.LastIncludedIndex,
		SnapshotTerm:  args.LastIncludedTerm,
	}
	rf.applyCond.Broadcast()
	rf.log.Debug("installed snapshot", "index", args.LastIncludedIndex)
}
