package raft

import "time"

// ticker drives elections: whenever a non-leader's election deadline passes
// without a valid heartbeat, it starts a campaign.
func (rf *Raft) ticker() {
	t := time.NewTicker(tickInterval)
	defer t.Stop()
	for {
		select {
		case <-rf.done:
			return
		case <-t.C:
		}
		rf.mu.Lock()
		if !rf.killed() && rf.role != Leader && !time.Now().Before(rf.electionDeadline) {
			rf.startCampaignLocked()
		}
		rf.mu.Unlock()
	}
}

// startCampaignLocked begins an election, preceded by a pre-vote round unless
// that is disabled. The pre-vote round does not touch persistent state, so a
// node that cannot reach a quorum never inflates its term.
func (rf *Raft) startCampaignLocked() {
	rf.resetElectionTimerLocked()
	if rf.cfg.DisablePreVote || len(rf.peers) == 1 {
		rf.startElectionLocked()
		return
	}
	rf.log.Debug("starting pre-vote", "term", rf.currentTerm)
	rf.requestVotesLocked(RequestVoteArgs{
		Term:         rf.currentTerm + 1,
		CandidateID:  rf.me,
		LastLogIndex: rf.lastIndexLocked(),
		LastLogTerm:  rf.lastTermLocked(),
		PreVote:      true,
	}, rf.startElectionLocked)
}

// startElectionLocked increments the term, votes for itself and asks everyone
// else for their vote.
func (rf *Raft) startElectionLocked() {
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.role = Candidate
	rf.leaderID = -1
	rf.dirty = true
	rf.resetElectionTimerLocked()
	rf.persistIfDirtyLocked() // the self-vote must be durable before anyone sees it
	rf.log.Debug("starting election", "term", rf.currentTerm)

	if rf.majority() == 1 {
		rf.becomeLeaderLocked()
		return
	}
	rf.requestVotesLocked(RequestVoteArgs{
		Term:         rf.currentTerm,
		CandidateID:  rf.me,
		LastLogIndex: rf.lastIndexLocked(),
		LastLogTerm:  rf.lastTermLocked(),
	}, rf.becomeLeaderLocked)
}

// requestVotesLocked sends args to every peer in parallel and calls won (with
// rf.mu held) exactly once if a majority, counting the candidate itself,
// grants the request while the campaign is still current.
func (rf *Raft) requestVotesLocked(args RequestVoteArgs, won func()) {
	votes := 1
	needed := rf.majority()
	for p := range rf.peers {
		if p == rf.me {
			continue
		}
		go func(p int) {
			var reply RequestVoteReply
			if err := rf.peers[p].Call(MethodRequestVote, &args, &reply); err != nil {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			defer rf.persistIfDirtyLocked()
			if rf.killed() {
				return
			}
			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				return
			}
			if !reply.VoteGranted {
				return
			}
			// Ignore replies that belong to a campaign that has since ended.
			expectTerm := args.Term
			if args.PreVote {
				expectTerm--
			}
			if rf.currentTerm != expectTerm || rf.role == Leader {
				return
			}
			if !args.PreVote && rf.role != Candidate {
				return
			}
			votes++
			if votes == needed {
				won()
			}
		}(p)
	}
}

func (rf *Raft) becomeLeaderLocked() {
	rf.log.Debug("became leader", "term", rf.currentTerm, "lastIndex", rf.lastIndexLocked())
	rf.role = Leader
	rf.leaderID = rf.me
	last := rf.lastIndexLocked()
	for i := range rf.peers {
		rf.nextIndex[i] = last + 1
		rf.matchIndex[i] = 0
	}
	// Append a no-op from the new term. Raft can only commit entries from the
	// current term by counting replicas, so this lets the leader commit
	// everything inherited from earlier terms promptly.
	rf.entries = append(rf.entries, LogEntry{Term: rf.currentTerm})
	rf.dirty = true
	rf.persistIfDirtyLocked()
	rf.matchIndex[rf.me] = rf.lastIndexLocked()
	rf.nextIndex[rf.me] = rf.lastIndexLocked() + 1
	rf.afterAppendLocked()
}

// upToDateLocked reports whether a candidate's log is at least as up to date as
// ours (Raft paper, section 5.4.1).
func (rf *Raft) upToDateLocked(lastIndex, lastTerm int) bool {
	myTerm := rf.lastTermLocked()
	if lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIndex >= rf.lastIndexLocked()
}

// RequestVote handles both pre-vote and real vote requests.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	defer rf.persistIfDirtyLocked()
	if rf.killed() {
		return
	}

	if args.PreVote {
		reply.Term = rf.currentTerm
		// Refuse if the candidate's would-be term is not ahead of ours, if we
		// are the leader, or if we have heard from a leader recently: the
		// candidate is probably the one that is cut off, not the leader.
		if args.Term <= rf.currentTerm || rf.role == Leader {
			return
		}
		if rf.leaderID != -1 && time.Since(rf.lastLeaderContact) < rf.cfg.ElectionTimeoutMin {
			return
		}
		reply.VoteGranted = rf.upToDateLocked(args.LastLogIndex, args.LastLogTerm)
		return
	}

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
		rf.leaderID = -1
	}
	reply.Term = rf.currentTerm
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateID) && rf.upToDateLocked(args.LastLogIndex, args.LastLogTerm) {
		rf.votedFor = args.CandidateID
		rf.dirty = true
		rf.resetElectionTimerLocked()
		reply.VoteGranted = true
		rf.log.Debug("granted vote", "to", args.CandidateID, "term", rf.currentTerm)
	}
}
