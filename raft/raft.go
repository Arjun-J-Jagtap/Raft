// Package raft implements the Raft consensus protocol: a replicated log that
// a set of servers keep identical as long as a majority of them are up and
// can talk to each other.
//
// A service built on Raft calls Start to propose a command, and receives
// every committed command, in the same order on every server, on its apply
// channel.
package raft

import (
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

	// TODO(replication): start the goroutine that delivers committed
	// entries on applyCh.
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
	// TODO(replication): append to the leader's log and begin replicating.
	return -1, rf.currentTerm, false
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

	// TODO(replication): check PrevLogIndex/PrevLogTerm, truncate
	// conflicting entries, append, advance commitIndex, set reply.Success.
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
	// TODO(persistence): encode the Figure 2 persistent state and
	// rf.persister.Save it alongside the current snapshot.
}

// readPersist restores state saved by persist. Callers must hold rf.mu or
// be the only goroutine with access to rf.
func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		return
	}
	// TODO(persistence): decode what persist wrote.
}

// becomeFollower steps down to follower, moving to term if it is newer
// (which also clears the vote). Callers must hold rf.mu
func (rf *Raft) becomeFollower(term int) {
	changed := term > rf.currentTerm || rf.role != follower
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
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
	go rf.heartbeatLoop(rf.currentTerm)
}

// heartbeatInterval is how often a leader contacts each follower. It must be
// well under the 300ms minimum election timeout (§5.6).
const heartbeatInterval = 100 * time.Millisecond

// heartbeatLoop sends AppendEntries to every peer each heartbeatInterval for
// as long as this server is leader in term. A loop left over from an earlier
// term notices the change and exits.
func (rf *Raft) heartbeatLoop(term int) {
	for !rf.killed() {
		rf.mu.Lock()
		if rf.role != leader || rf.currentTerm != term {
			rf.mu.Unlock()
			return
		}
		// TODO(replication): fill in PrevLogIndex, PrevLogTerm and Entries
		// per peer from nextIndex (S15).
		args := AppendEntriesArgs{
			Term:         rf.currentTerm,
			LeaderID:     rf.me,
			LeaderCommit: rf.commitIndex,
		}
		rf.mu.Unlock()

		for peer := range rf.n {
			if peer != rf.me {
				go rf.sendHeartbeat(peer, args)
			}
		}
		time.Sleep(heartbeatInterval)
	}
}

// sendHeartbeat sends one AppendEntries to peer and handles the reply.
func (rf *Raft) sendHeartbeat(peer int, args AppendEntriesArgs) {
	var reply AppendEntriesReply
	if !rf.sendAppendEntries(peer, &args, &reply) {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if reply.Term > rf.currentTerm {
		rf.becomeFollower(reply.Term)
	}
}
