package raft

// applier delivers committed entries (and installed snapshots) to the
// application, strictly in order, from a single goroutine. Delivery happens
// outside rf.mu because the application may call back into Raft (for example
// Snapshot) while handling a message.
func (rf *Raft) applier() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for !rf.killed() {
		if rf.pendingSnapshot != nil {
			msg := *rf.pendingSnapshot
			rf.pendingSnapshot = nil
			rf.mu.Unlock()
			rf.deliver(msg)
			rf.mu.Lock()
			continue
		}

		if rf.lastApplied < rf.commitIndex {
			from := rf.lastApplied + 1
			if from <= rf.snapIndex {
				from = rf.snapIndex + 1
			}
			to := rf.commitIndex
			msgs := make([]ApplyMsg, 0, to-from+1)
			for i := from; i <= to; i++ {
				e := rf.entries[i-rf.snapIndex]
				msgs = append(msgs, ApplyMsg{
					CommandValid: true,
					Command:      e.Command,
					CommandIndex: i,
					CommandTerm:  e.Term,
				})
			}
			rf.mu.Unlock()
			for _, m := range msgs {
				if !rf.deliver(m) {
					break
				}
			}
			rf.mu.Lock()
			// A snapshot installed in the meantime may already have moved
			// lastApplied beyond this batch; never move it backwards.
			if to > rf.lastApplied {
				rf.lastApplied = to
			}
			continue
		}

		rf.applyCond.Wait()
	}
}

// deliver sends msg to the application, giving up if the node is killed.
func (rf *Raft) deliver(msg ApplyMsg) bool {
	select {
	case rf.applyCh <- msg:
		return true
	case <-rf.done:
		return false
	}
}
