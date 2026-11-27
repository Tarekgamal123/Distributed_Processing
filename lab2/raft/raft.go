package raft

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"math/big"
	"sync"
	"sync/atomic"
	"time"

	"lab1/rpc"
)

const (
	heartbeatInterval  = 110 * time.Millisecond // <= 10 heartbeats/sec per Lab 2 spec (safe margin)
	minElectionTimeout = 300 * time.Millisecond
	maxElectionTimeout = 500 * time.Millisecond
)

type serverState int

const (
	stateFollower serverState = iota
	stateCandidate
	stateLeader
)

// ApplyMsg is sent on applyCh when a log entry is committed.
// UseSnapshot and Snapshot are retained for interface compatibility and ignored in Lab 2.
type ApplyMsg struct {
	Index       int
	Command     any
	UseSnapshot bool
	Snapshot    []byte
}

// LogEntry represents a single entry in the replicated log.
type LogEntry struct {
	Term    int
	Command any
}

// UnmarshalJSON preserves integer commands when decoded through JSON over lab1/rpc.
func (e *LogEntry) UnmarshalJSON(data []byte) error {
	var raw struct {
		Term    int             `json:"Term"`
		Command json.RawMessage `json:"Command"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	e.Term = raw.Term
	if len(raw.Command) == 0 || string(raw.Command) == "null" {
		e.Command = nil
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw.Command))
	dec.UseNumber()
	var val any
	if err := dec.Decode(&val); err != nil {
		return err
	}
	e.Command = normalizeJSONValue(val)
	return nil
}

func normalizeJSONValue(v any) any {
	switch x := v.(type) {
	case json.Number:
		if i, err := x.Int64(); err == nil {
			return int(i)
		}
		if f, err := x.Float64(); err == nil {
			return f
		}
		return x.String()
	case []any:
		for i, elem := range x {
			x[i] = normalizeJSONValue(elem)
		}
		return x
	case map[string]any:
		for k, elem := range x {
			x[k] = normalizeJSONValue(elem)
		}
		return x
	default:
		return v
	}
}

// RequestVoteArgs holds arguments for RequestVote RPC.
type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// RequestVoteReply holds results for RequestVote RPC.
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// AppendEntriesArgs holds arguments for AppendEntries RPC.
type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

// AppendEntriesReply holds results for AppendEntries RPC.
type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictTerm  int
	ConflictIndex int
}

// Raft implements a single Raft consensus peer.
type Raft struct {
	mu          sync.Mutex
	peers       []*rpc.Client
	me          int
	dead        int32
	killOnce    sync.Once
	killCh      chan struct{}
	applierDone chan struct{}
	server      *rpc.Server
	applyCh     chan ApplyMsg
	applyCond   *sync.Cond

	// Persistent state on all servers (kept in memory for Lab 2)
	currentTerm int
	votedFor    int
	log         []LogEntry // 1-indexed; log[0] is a dummy entry with Term 0

	// Volatile state on all servers
	state           serverState
	commitIndex     int
	lastApplied     int
	electionReset   time.Time
	electionTimeout time.Duration

	// Volatile state on leaders
	nextIndex  []int
	matchIndex []int
}

// Make creates a Raft server instance and starts its RPC server (if peers[me] has an address)
// along with background election/heartbeat and applier goroutines.
func Make(peers []*rpc.Client, me int, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{
		peers:       peers,
		me:          me,
		killCh:      make(chan struct{}),
		applierDone: make(chan struct{}),
		applyCh:     applyCh,

		currentTerm: 0,
		votedFor:    -1,
		log:         []LogEntry{{Term: 0}},

		state:       stateFollower,
		commitIndex: 0,
		lastApplied: 0,

		nextIndex:  make([]int, len(peers)),
		matchIndex: make([]int, len(peers)),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.resetElectionTimerLocked()

	if me >= 0 && me < len(peers) && peers[me] != nil && peers[me].Address != "" {
		srv, err := rpc.NewServer(rf)
		if err == nil {
			if err := srv.Start(peers[me].Address); err == nil {
				rf.server = srv
			}
		}
	}

	go rf.ticker()
	go rf.applier()

	return rf
}

// Address returns the TCP address the Raft RPC server is listening on, if started.
func (rf *Raft) Address() string {
	if rf.server == nil {
		return ""
	}
	return rf.server.Address()
}

// GetState returns currentTerm and whether this peer believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == stateLeader && !rf.killed()
}

// Start begins agreement on a new log entry if this peer is the leader.
func (rf *Raft) Start(command any) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.killed() || rf.state != stateLeader {
		return -1, rf.currentTerm, false
	}

	rf.log = append(rf.log, LogEntry{
		Term:    rf.currentTerm,
		Command: command,
	})
	index := len(rf.log) - 1
	term := rf.currentTerm
	rf.matchIndex[rf.me] = index
	rf.nextIndex[rf.me] = index + 1

	go rf.broadcastAppendEntries(term)

	return index, term, true
}

// Kill stops the Raft peer cleanly.
func (rf *Raft) Kill() {
	rf.killOnce.Do(func() {
		atomic.StoreInt32(&rf.dead, 1)
		close(rf.killCh)
		rf.mu.Lock()
		rf.applyCond.Broadcast()
		rf.mu.Unlock()
		if rf.server != nil {
			_ = rf.server.Stop()
		}
		<-rf.applierDone
	})
}

func (rf *Raft) killed() bool {
	return atomic.LoadInt32(&rf.dead) == 1
}

func (rf *Raft) resetElectionTimerLocked() {
	rf.electionReset = time.Now()
	spread := int64(maxElectionTimeout - minElectionTimeout)
	n, err := rand.Int(rand.Reader, big.NewInt(spread))
	var offset time.Duration
	if err == nil {
		offset = time.Duration(n.Int64())
	}
	rf.electionTimeout = minElectionTimeout + offset
}

// RequestVote handles incoming RequestVote RPCs via lab1/rpc reflection.
func (rf *Raft) RequestVote(args RequestVoteArgs) RequestVoteReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply := RequestVoteReply{
		Term:        rf.currentTerm,
		VoteGranted: false,
	}

	if args.Term < rf.currentTerm {
		return reply
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	}
	reply.Term = rf.currentTerm

	myLastIndex := len(rf.log) - 1
	myLastTerm := rf.log[myLastIndex].Term
	upToDate := args.LastLogTerm > myLastTerm ||
		(args.LastLogTerm == myLastTerm && args.LastLogIndex >= myLastIndex)

	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
		rf.votedFor = args.CandidateId
		rf.resetElectionTimerLocked()
		reply.VoteGranted = true
	}

	return reply
}

// AppendEntries handles incoming AppendEntries RPCs via lab1/rpc reflection.
func (rf *Raft) AppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply := AppendEntriesReply{
		Term:    rf.currentTerm,
		Success: false,
	}

	if args.Term < rf.currentTerm {
		return reply
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	} else if rf.state == stateCandidate {
		rf.state = stateFollower
	}
	rf.resetElectionTimerLocked()
	reply.Term = rf.currentTerm

	if args.PrevLogIndex >= len(rf.log) {
		reply.ConflictTerm = -1
		reply.ConflictIndex = len(rf.log)
		return reply
	}

	if args.PrevLogIndex > 0 && rf.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		conflictTerm := rf.log[args.PrevLogIndex].Term
		reply.ConflictTerm = conflictTerm
		idx := args.PrevLogIndex
		for idx > 1 && rf.log[idx-1].Term == conflictTerm {
			idx--
		}
		reply.ConflictIndex = idx
		return reply
	}

	// Append any new entries and resolve conflicts without truncating valid prefix entries.
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx < len(rf.log) {
			if rf.log[idx].Term != entry.Term {
				rf.log = rf.log[:idx]
				rf.log = append(rf.log, args.Entries[i:]...)
				break
			}
		} else {
			rf.log = append(rf.log, args.Entries[i:]...)
			break
		}
	}

	if args.LeaderCommit > rf.commitIndex {
		lastNewIndex := args.PrevLogIndex + len(args.Entries)
		newCommit := args.LeaderCommit
		if lastNewIndex < newCommit {
			newCommit = lastNewIndex
		}
		if newCommit > rf.commitIndex {
			rf.commitIndex = newCommit
			rf.applyCond.Signal()
		}
	}

	reply.Success = true
	return reply
}

func (rf *Raft) becomeFollowerLocked(term int) {
	rf.currentTerm = term
	rf.state = stateFollower
	rf.votedFor = -1
}

func (rf *Raft) ticker() {
	for !rf.killed() {
		rf.mu.Lock()
		state := rf.state
		term := rf.currentTerm
		timedOut := state != stateLeader && time.Since(rf.electionReset) >= rf.electionTimeout
		rf.mu.Unlock()

		if state == stateLeader {
			rf.broadcastAppendEntries(term)
			time.Sleep(heartbeatInterval)
			continue
		}

		if timedOut {
			rf.startElection()
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func (rf *Raft) startElection() {
	rf.mu.Lock()
	if rf.killed() || rf.state == stateLeader {
		rf.mu.Unlock()
		return
	}

	rf.state = stateCandidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.resetElectionTimerLocked()

	term := rf.currentTerm
	lastIndex := len(rf.log) - 1
	lastTerm := rf.log[lastIndex].Term
	votes := 1
	majority := len(rf.peers)/2 + 1
	rf.mu.Unlock()

	args := RequestVoteArgs{
		Term:         term,
		CandidateId:  rf.me,
		LastLogIndex: lastIndex,
		LastLogTerm:  lastTerm,
	}

	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		go func(peerIdx int) {
			client := rf.peers[peerIdx]
			if client == nil {
				return
			}
			var reply RequestVoteReply
			if err := client.Call("RequestVote", &reply, args); err != nil {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if rf.killed() {
				return
			}
			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				rf.resetElectionTimerLocked()
				return
			}
			if rf.state != stateCandidate || rf.currentTerm != term {
				return
			}
			if reply.VoteGranted {
				votes++
				if votes >= majority && rf.state == stateCandidate {
					rf.becomeLeaderLocked()
					go rf.broadcastAppendEntries(rf.currentTerm)
				}
			}
		}(peer)
	}
}

func (rf *Raft) becomeLeaderLocked() {
	rf.state = stateLeader
	lastIdx := len(rf.log)
	for i := range rf.peers {
		rf.nextIndex[i] = lastIdx
		rf.matchIndex[i] = 0
	}
	rf.matchIndex[rf.me] = lastIdx - 1
}

func (rf *Raft) broadcastAppendEntries(term int) {
	rf.mu.Lock()
	if rf.killed() || rf.state != stateLeader || rf.currentTerm != term {
		rf.mu.Unlock()
		return
	}

	leaderCommit := rf.commitIndex
	peerArgs := make([]*AppendEntriesArgs, len(rf.peers))
	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		nextIdx := rf.nextIndex[peer]
		if nextIdx < 1 {
			nextIdx = 1
		}
		if nextIdx > len(rf.log) {
			nextIdx = len(rf.log)
		}
		prevIdx := nextIdx - 1
		prevTerm := rf.log[prevIdx].Term

		entries := make([]LogEntry, len(rf.log)-nextIdx)
		copy(entries, rf.log[nextIdx:])

		peerArgs[peer] = &AppendEntriesArgs{
			Term:         term,
			LeaderId:     rf.me,
			PrevLogIndex: prevIdx,
			PrevLogTerm:  prevTerm,
			Entries:      entries,
			LeaderCommit: leaderCommit,
		}
	}
	rf.mu.Unlock()

	for peer, args := range peerArgs {
		if args == nil {
			continue
		}
		go func(peerIdx int, req *AppendEntriesArgs) {
			client := rf.peers[peerIdx]
			if client == nil {
				return
			}
			var reply AppendEntriesReply
			if err := client.Call("AppendEntries", &reply, *req); err != nil {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()

			if rf.killed() {
				return
			}
			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				rf.resetElectionTimerLocked()
				return
			}
			if rf.state != stateLeader || rf.currentTerm != term {
				return
			}

			if reply.Success {
				newMatch := req.PrevLogIndex + len(req.Entries)
				if newMatch > rf.matchIndex[peerIdx] {
					rf.matchIndex[peerIdx] = newMatch
				}
				if newMatch+1 > rf.nextIndex[peerIdx] {
					rf.nextIndex[peerIdx] = newMatch + 1
				}
				rf.advanceCommitIndexLocked()
				return
			}

			// Only step back nextIndex if this reply matches what we currently expect
			// and hasn't already been surpassed by confirmed matchIndex.
			if rf.nextIndex[peerIdx] == req.PrevLogIndex+1 && rf.matchIndex[peerIdx] < req.PrevLogIndex {
				if reply.ConflictTerm == -1 {
					rf.nextIndex[peerIdx] = reply.ConflictIndex
				} else {
					found := -1
					for idx := len(rf.log) - 1; idx >= 1; idx-- {
						if rf.log[idx].Term == reply.ConflictTerm {
							found = idx
							break
						}
					}
					if found != -1 {
						rf.nextIndex[peerIdx] = found + 1
					} else {
						rf.nextIndex[peerIdx] = reply.ConflictIndex
					}
				}
				if rf.nextIndex[peerIdx] < 1 {
					rf.nextIndex[peerIdx] = 1
				}
			}
		}(peer, args)
	}
}

func (rf *Raft) advanceCommitIndexLocked() {
	majority := len(rf.peers)/2 + 1
	for n := len(rf.log) - 1; n > rf.commitIndex; n-- {
		if rf.log[n].Term != rf.currentTerm {
			continue
		}
		count := 1
		for peer := range rf.peers {
			if peer != rf.me && rf.matchIndex[peer] >= n {
				count++
			}
		}
		if count >= majority {
			rf.commitIndex = n
			rf.applyCond.Signal()
			break
		}
	}
}

func (rf *Raft) applier() {
	defer close(rf.applierDone)
	for {
		rf.mu.Lock()
		for !rf.killed() && rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
		}
		if rf.killed() {
			rf.mu.Unlock()
			return
		}

		first := rf.lastApplied + 1
		last := rf.commitIndex
		msgs := make([]ApplyMsg, 0, last-first+1)
		for idx := first; idx <= last; idx++ {
			msgs = append(msgs, ApplyMsg{
				Index:   idx,
				Command: rf.log[idx].Command,
			})
		}
		rf.lastApplied = last
		rf.mu.Unlock()

		for _, msg := range msgs {
			if rf.killed() {
				return
			}
			select {
			case rf.applyCh <- msg:
			case <-rf.killCh:
				return
			}
		}
	}
}