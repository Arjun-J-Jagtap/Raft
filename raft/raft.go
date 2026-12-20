// Package raft implements the Raft consensus protocol: a replicated log that
// a set of servers keep identical as long as a majority of them are up and
// can talk to each other.
//
// A service built on Raft calls Start to propose a command, and receives
// every committed command, in the same order on every server, on its apply
// channel.
package raft

import (
	"bytes"
	"encoding/gob"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

type role int

const (
	follower role = iota
	candidate
	leader
)

// Raft is one server's view of the replicated log.
type Raft struct {
	mu        sync.Mutex
	me        int // this server's index in 0..n-1
	n         int // cluster size
	transport Transport
	persister *Persister
	applyCh   chan<- ApplyMsg
	dead      atomic.Bool

	role             role // follower, candidate or leader
	electionDeadline time.Time

	// Persistent state on all servers (Figure 2). Must reach stable
	// storage before replying to any RPC that observed or changed it.
	currentTerm int
	votedFor    int        // candidate voted for in currentTerm, or -1
	log         []LogEntry // log[0] is a sentinel so real entries start at index 1

	// Volatile state on all servers.
	commitIndex int // highest index known to be committed
	lastApplied int // highest index sent on applyCh

	// Volatile state on leaders, reinitialized after each election.
	nextIndex  []int // per peer: next log index to send
	matchIndex []int // per peer: highest index known to be replicated
}

// Make creates server `me` of an n-server cluster and returns immediately;
// any long-running work happens in goroutines.
//
// transport reaches the other servers, persister holds this server's stable
// state (and any state it saved before a crash), and every committed entry is
// delivered on applyCh in log order.
func Make(me, n int, transport Transport, persister *Persister, applyCh chan<- ApplyMsg) *Raft {
	rf := &Raft{
		me:         me,
		n:          n,
		transport:  transport,
		persister:  persister,
		applyCh:    applyCh,
		votedFor:   -1,
		log:        []LogEntry{{Term: 0}},
		nextIndex:  make([]int, n),
		matchIndex: make([]int, n),
	}
	rf.readPersist(persister.ReadRaftState())

	rf.resetElectionTimer()
	go rf.ticker()
	go rf.applier()
	return rf
}

// State returns the current term and whether this server believes it is the
// leader.
func (rf *Raft) State() (term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == leader
}

// Start proposes command for the replicated log. If this server is not the
// leader it returns isLeader=false. Otherwise it appends the command and
// returns immediately with the index the command will occupy if it is ever
// committed. Start does not wait for, or promise, commitment: the leader may
// lose its term first.
func (rf *Raft) Start(command any) (index, term int, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.role != leader {
		return -1, rf.currentTerm, false
	}

	// Nothing is sent here: the next heartbeat round carries the entry.
	rf.log = append(rf.log, LogEntry{rf.currentTerm, command})
	ind := len(rf.log) - 1
	rf.dlog("appends index %d", ind)
	// The leader's own copy counts toward the majority in advanceCommit, so
	// it must survive a crash too.
	rf.persist()
	return ind, rf.currentTerm, true
}

// Snapshot tells Raft that the service has captured all state up to and
// including index in snapshot, so log entries through index can be
// discarded.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// TODO(snapshots): trim the log and persist the snapshot with the state.
}

// Kill stops the server. Goroutines should check killed and exit, so a
// stopped server stops sending RPCs and applying entries.
func (rf *Raft) Kill() {
	rf.dead.Store(true)
}

func (rf *Raft) killed() bool {
	return rf.dead.Load()
}

// RequestVote handles a candidate's vote request (§5.2, §5.4.1).
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.VoteGranted = false
		reply.Term = rf.currentTerm
		return
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}

	reply.Term = rf.currentTerm

	canVote := rf.votedFor == -1 || rf.votedFor == args.CandidateID

	// §5.4.1: compare last terms first; only on a tie does length decide.
	last := len(rf.log) - 1
	lastTerm := rf.log[last].Term
	upToDate := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= last)

	if canVote && upToDate {
		rf.votedFor = args.CandidateID
		rf.resetElectionTimer()
		reply.VoteGranted = true
		rf.dlog("votes for S%d", args.CandidateID)
		// Saved before the reply goes back, or a crash right after could let
		// me vote twice in this term.
		rf.persist()
	}
}

// AppendEntries handles log replication and heartbeats from the leader
// (§5.3).
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}

	// args.LeaderID is the leader for args.Term. A higher term moves us to
	// it; a candidate in the same term steps down and keeps its vote.
	rf.becomeFollower(args.Term)
	rf.resetElectionTimer()

	reply.Term = rf.currentTerm

	// The checkpoint: accept entries only if my log matches the leader's at
	// PrevLogIndex. Otherwise say no, with a hint (ConflictTerm,
	// ConflictIndex) so the leader can skip back a whole term at a time.
	if args.PrevLogIndex >= len(rf.log) {
		// Too short: there is nothing at PrevLogIndex to compare.
		reply.Success = false
		reply.ConflictTerm = -1
		reply.ConflictIndex = len(rf.log)
		return
	}
	if term := rf.log[args.PrevLogIndex].Term; term != args.PrevLogTerm {
		// Report the conflicting term and where it starts in my log.
		// log[0] has term 0, which never conflicts, so this stops by index 1.
		first := args.PrevLogIndex
		for rf.log[first-1].Term == term {
			first--
		}
		reply.Success = false
		reply.ConflictTerm = term
		reply.ConflictIndex = first
		return
	}

	// Merge the entries. Skip ones I already have; at the first one that is
	// new or conflicts, cut my log there and take the rest. Never truncate
	// on a match: a delayed, shorter message would erase entries I already
	// told the leader I have.
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx < len(rf.log) && rf.log[idx].Term == entry.Term {
			continue
		}
		rf.log = append(rf.log[:idx], args.Entries[i:]...)
		rf.dlog("log now ends at %d", len(rf.log)-1)
		// Saved before replying Success: the leader counts that reply toward
		// committing these entries.
		rf.persist()
		break
	}

	reply.Success = true

	// Commit no further than this message proved my log matches the
	// leader's; anything after that in my log may be stale junk. Only ever
	// move forward: a delayed message can prove less than one already did.
	if commit := min(args.LeaderCommit, args.PrevLogIndex+len(args.Entries)); commit > rf.commitIndex {
		rf.commitIndex = commit
		rf.dlog("commitIndex %d", rf.commitIndex)
	}
}

// InstallSnapshot replaces a far-behind follower's log prefix with the
// leader's snapshot (§7).
func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	// TODO(snapshots): install the snapshot and deliver it on applyCh.
	reply.Term = rf.currentTerm
}

// persist saves currentTerm, votedFor and the log to stable storage.
// Callers must hold rf.mu.
func (rf *Raft) persist() {
	// gob writes values one after another with no names, so readPersist
	// must decode them in exactly this order.
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	for _, v := range []any{rf.currentTerm, rf.votedFor, rf.log} {
		if err := enc.Encode(v); err != nil {
			// Saving nothing and carrying on would break the promise this
			// server is about to make (a vote, a Success reply).
			panic("raft: persist: " + err.Error())
		}
	}
	// Save replaces both values at once; pass the snapshot through unchanged.
	rf.persister.Save(buf.Bytes(), rf.persister.ReadSnapshot())
}

// readPersist restores state saved by persist. Callers must hold rf.mu or
// be the only goroutine with access to rf.
func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		return // first boot: nothing saved yet, keep the defaults from Make
	}
	// Decode in the order persist encoded, into locals first: a half-loaded
	// state (say, a new term with an old vote) is worse than none.
	dec := gob.NewDecoder(bytes.NewReader(data))
	var term, votedFor int
	var log []LogEntry
	for _, v := range []any{&term, &votedFor, &log} {
		if err := dec.Decode(v); err != nil {
			// Corrupt saved state: carrying on could mean voting twice or
			// forgetting committed entries.
			panic("raft: readPersist: " + err.Error())
		}
	}
	rf.currentTerm, rf.votedFor, rf.log = term, votedFor, log
}

// becomeFollower steps down to follower, moving to term if it is newer
// (which also clears the vote). Callers must hold rf.mu.
func (rf *Raft) becomeFollower(term int) {
	changed := term > rf.currentTerm || rf.role != follower
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
		rf.persist()
	}
	rf.role = follower
	if changed {
		rf.dlog("becomes follower")
	}
}

// resetElectionTimer picks a new random election deadline 300-600ms from now.
// Callers must hold rf.mu.
func (rf *Raft) resetElectionTimer() {
	timeout := 300*time.Millisecond + rand.N(300*time.Millisecond)
	rf.electionDeadline = time.Now().Add(timeout)
}

// ticker runs for the life of the server and starts an election whenever the
// election deadline passes without word from a leader.
func (rf *Raft) ticker() {
	for !rf.killed() {
		rf.mu.Lock()
		if rf.role != leader && time.Now().After(rf.electionDeadline) {
			rf.startElection()
		}
		rf.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}
}

// startElection begins a new term as a candidate and asks every peer for its
// vote (§5.2). Callers must hold rf.mu.
func (rf *Raft) startElection() {
	rf.currentTerm++
	rf.role = candidate
	rf.votedFor = rf.me
	rf.resetElectionTimer()
	rf.dlog("starts election")
	// The new term and the vote for myself are saved before any RequestVote
	// goes out.
	rf.persist()

	last := len(rf.log) - 1
	args := RequestVoteArgs{
		Term:         rf.currentTerm,
		CandidateID:  rf.me,
		LastLogIndex: last,
		LastLogTerm:  rf.log[last].Term,
	}

	votes := 1
	for peer := range rf.n {
		if peer != rf.me {
			go rf.requestVote(peer, args, &votes)
		}
	}
}

// requestVote asks one peer for its vote and handles the reply. It sends
// without holding rf.mu, so a slow or unreachable peer blocks nothing else.
func (rf *Raft) requestVote(peer int, args RequestVoteArgs, votes *int) {
	var reply RequestVoteReply
	if !rf.sendRequestVote(peer, &args, &reply) {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.dlog("vote from S%d in T%d: granted=%v", peer, reply.Term, reply.VoteGranted)

	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		return
	}

	if (rf.role != candidate) || (rf.currentTerm != args.Term) {
		return
	}

	if reply.VoteGranted {
		*votes++
	}

	if *votes > rf.n/2 {
		rf.becomeLeader()
	}
}

// becomeLeader takes over as leader after winning an election.
// Callers must hold rf.mu.
func (rf *Raft) becomeLeader() {
	rf.role = leader
	rf.dlog("becomes leader")

	// Figure 2: reinitialized after every election. Guess that each follower
	// is caught up (nextIndex) but trust nothing yet (matchIndex).
	for i := range rf.n {
		rf.nextIndex[i] = len(rf.log)
		rf.matchIndex[i] = 0
	}

	go rf.heartbeatLoop(rf.currentTerm)
}

// heartbeatInterval is how often a leader contacts each follower. It must be
// well under the 300ms minimum election timeout (§5.6).
const heartbeatInterval = 100 * time.Millisecond

// heartbeatLoop sends AppendEntries to every peer each heartbeatInterval for
// as long as this server is leader in term, carrying whatever entries each
// peer is missing (none, for a peer that is caught up). A loop left over from
// an earlier term notices the change and exits.
func (rf *Raft) heartbeatLoop(term int) {
	for !rf.killed() {
		rf.mu.Lock()
		if rf.role != leader || rf.currentTerm != term {
			rf.mu.Unlock()
			return
		}
		// Each follower can be at a different point in the log, so build
		// its message from its own nextIndex.
		for peer := range rf.n {
			if peer == rf.me {
				continue
			}
			prev := rf.nextIndex[peer] - 1
			args := AppendEntriesArgs{
				Term:         rf.currentTerm,
				LeaderID:     rf.me,
				PrevLogIndex: prev,
				PrevLogTerm:  rf.log[prev].Term,
				// A copy: rf.log[prev+1:] alone would share memory with
				// rf.log, which Start keeps appending to after we unlock.
				Entries:      append([]LogEntry(nil), rf.log[prev+1:]...),
				LeaderCommit: rf.commitIndex,
			}
			go rf.sendHeartbeat(peer, args)
		}
		rf.mu.Unlock()
		time.Sleep(heartbeatInterval)
	}
}

// sendHeartbeat sends one AppendEntries to peer and updates nextIndex,
// matchIndex and commitIndex from the reply.
func (rf *Raft) sendHeartbeat(peer int, args AppendEntriesArgs) {
	var reply AppendEntriesReply
	if !rf.sendAppendEntries(peer, &args, &reply) {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
		return
	}
	// The reply belongs to a term that is over.
	if rf.role != leader || rf.currentTerm != args.Term {
		return
	}

	if reply.Success {
		// Computed from args, not len(rf.log): entries Start appended while
		// this RPC was in flight aren't proven yet.
		rf.matchIndex[peer] = max(rf.matchIndex[peer], args.PrevLogIndex+len(args.Entries))
		rf.nextIndex[peer] = rf.matchIndex[peer] + 1
		rf.advanceCommit()
		return
	}

	// Fast back-off (end of §5.3): use the follower's hint to skip a whole
	// term per round trip instead of one entry.
	next := reply.ConflictIndex
	if reply.ConflictTerm != -1 {
		// If I also have entries from ConflictTerm, they match the
		// follower's up to my last one; resume right after it.
		for i := len(rf.log) - 1; i > 0 && rf.log[i].Term >= reply.ConflictTerm; i-- {
			if rf.log[i].Term == reply.ConflictTerm {
				next = i + 1
				break
			}
		}
	}
	// Always retry below the index that was just rejected (so the search
	// makes progress), never raise nextIndex on a late reply, and never go
	// below what is already proven to match.
	rf.nextIndex[peer] = max(rf.matchIndex[peer]+1, min(next, args.PrevLogIndex, rf.nextIndex[peer]))
	rf.dlog("S%d rejects at %d; nextIndex now %d", peer, args.PrevLogIndex, rf.nextIndex[peer])
}

// advanceCommit moves the leader's commitIndex to the highest index stored on
// a majority, counting only entries from the current term (§5.3, §5.4.2).
// Callers must hold rf.mu.
func (rf *Raft) advanceCommit() {
	// Try candidates from the end of the log down. The first n that passes
	// is the answer, since committing n commits everything before it.
	// Indexes at or below commitIndex are already committed.
	for n := len(rf.log) - 1; n > rf.commitIndex; n-- {
		// The previous-term rule (§5.4.2, Figure 8): only entries from this
		// leader's own term are committed by counting replicas. Terms never
		// decrease along a log, so nothing further down qualifies either.
		if rf.log[n].Term != rf.currentTerm {
			break
		}

		// The leader always holds its own entries; matchIndex covers the rest.
		count := 1
		for peer := range rf.n {
			if peer != rf.me && rf.matchIndex[peer] >= n {
				count++
			}
		}

		if count > rf.n/2 {
			rf.commitIndex = n
			rf.dlog("commits through %d", n)
			break
		}
	}
}

// applier delivers committed entries on applyCh, in order, for the life of
// the server.
func (rf *Raft) applier() {
	for !rf.killed() {
		rf.mu.Lock()
		if rf.lastApplied >= rf.commitIndex {
			// Nothing new is committed; check again shortly.
			rf.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
			continue
		}

		rf.lastApplied++
		msg := ApplyMsg{
			CommandValid: true,
			Command:      rf.log[rf.lastApplied].Command,
			CommandIndex: rf.lastApplied,
			CommandTerm:  rf.log[rf.lastApplied].Term,
		}
		rf.mu.Unlock()

		// Never hold rf.mu while sending: the service may call Start (which
		// takes rf.mu) before it reads this message, and the two would wait
		// on each other forever.
		rf.applyCh <- msg
	}
}
