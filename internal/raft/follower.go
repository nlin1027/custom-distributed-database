package raft

import "fmt"

// AppendEntriesArgs is what the leader sends a follower: new entries to add
// (none, for a heartbeat), plus where they go in the log.
type AppendEntriesArgs struct {
	Term         int        // the leader's term
	LeaderID     int        // lets followers point clients at the leader (stage 4)
	PrevLogIndex int        // index of the entry just BEFORE Entries
	PrevLogTerm  int        // term of that entry, for the consistency check
	Entries      []LogEntry // entries to store; empty for a heartbeat
	LeaderCommit int        // the leader's commitIndex
}

// AppendEntriesReply is the follower's answer.
type AppendEntriesReply struct {
	Term    int  // the follower's term; a leader that sees a newer one steps down
	Success bool // true if the follower's log matched at PrevLogIndex
}

// AppendEntries is the follower side of replication. The leader calls it over
// RPC. The numbered rules are the "Receiver implementation" rules for
// AppendEntries in Figure 2 of the Raft paper.
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.stopped {
		return ErrStopped
	}

	// Rule 1: refuse a leader from an older term. It was replaced while it
	// wasn't looking. Our reply carries the newer term, and that is how it
	// finds out and steps down.
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return nil
	}

	// The sender is the leader of args.Term. If that term is newer than ours,
	// move to it. If we are a candidate in that same term, someone else won
	// it: stop campaigning and follow them.
	if rf.role == Leader && args.Term == rf.currentTerm {
		// Each node votes once per term and a leader needs a majority, so a
		// term can never have two leaders (Election Safety). If it did, two
		// leaders could commit different entries at the same index.
		panic(fmt.Sprintf("raft: node %d and node %d are both leader of term %d", rf.me, args.LeaderID, args.Term))
	}
	rf.becomeFollower(args.Term) // does nothing if we already follow this term
	rf.leaderID = args.LeaderID
	rf.resetElectionTimer() // the leader is alive: no election needed
	reply.Term = rf.currentTerm

	// Rule 2, the consistency check: the leader says "the entry right before
	// these new ones is at PrevLogIndex, with term PrevLogTerm". If we do not
	// have that exact entry, our log does not match the leader's at that
	// point, so we refuse. The leader then retries one entry further back.
	if args.PrevLogIndex > rf.lastLogIndex() {
		return nil // our log is too short: we are missing entries
	}
	if rf.termAt(args.PrevLogIndex) != args.PrevLogTerm {
		return nil // we have a DIFFERENT entry there, from another leader
	}

	// The check passed, so our log equals the leader's up to PrevLogIndex.
	// (Log Matching Property: if two logs have an entry with the same index and
	// term, they are identical up to and including that entry.)

	// Rules 3 and 4: store the new entries. Skip any we already have. If an
	// existing entry conflicts with a new one (same index, different term),
	// delete it and everything after it, then append the rest.
	for i, entry := range args.Entries {
		index := args.PrevLogIndex + 1 + i
		if index <= rf.lastLogIndex() {
			if rf.termAt(index) == entry.Term {
				continue // already have this exact entry
			}
			if index <= rf.commitIndex {
				panic(fmt.Sprintf("raft: node %d asked to overwrite committed entry %d", rf.me, index))
			}
			rf.log = rf.log[:index] // conflict: drop it and everything after
		}
		rf.log = append(rf.log, args.Entries[i:]...)
		break
	}
	// Why not just truncate at PrevLogIndex+1 and append everything? Because
	// RPCs can arrive late. An old, delayed AppendEntries would then cut off
	// newer entries we already acknowledged.

	// Rule 5: learn what the leader has committed. Only up to the last entry
	// this RPC proved we share with the leader; anything after that in our log
	// might still be wrong.
	if args.LeaderCommit > rf.commitIndex {
		lastNew := args.PrevLogIndex + len(args.Entries)
		if newCommit := min(args.LeaderCommit, lastNew); newCommit > rf.commitIndex {
			rf.commitIndex = newCommit
			rf.applyCond.Signal()
		}
	}

	reply.Success = true
	return nil
}
