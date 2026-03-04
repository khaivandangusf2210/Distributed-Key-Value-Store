package raft

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"slices"
	"sync"
	"time"

	pb "distributedkv/proto"
)

var ErrNotLeader = errors.New("not leader")

type applyResult struct {
	data []byte
	err  error
}

type Node struct {
	mu                sync.Mutex
	cfg               Config
	logger            *slog.Logger
	storage           *storage
	stateMachine      StateMachine
	transport         PeerTransport
	currentTerm       uint64
	votedFor          string
	log               []*pb.LogEntry
	commitIndex       uint64
	lastApplied       uint64
	role              Role
	leaderID          string
	snapshotMeta      SnapshotMeta
	snapshotData      []byte
	nextIndex         map[string]uint64
	matchIndex        map[string]uint64
	waiters           map[uint64]chan applyResult
	electionResetCh   chan struct{}
	applyNotifyCh     chan struct{}
	stopCh            chan struct{}
	stopped           chan struct{}
	lastSnapshotIndex uint64
}

func NewNode(cfg Config, stateMachine StateMachine, transport PeerTransport) (*Node, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	store, state, snapshot, err := openStorage(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	node := &Node{
		cfg:             cfg,
		logger:          cfg.Logger.With("node_id", cfg.NodeID, "shard_id", cfg.ShardID),
		storage:         store,
		stateMachine:    stateMachine,
		transport:       transport,
		currentTerm:     state.CurrentTerm,
		votedFor:        state.VotedFor,
		log:             state.Log,
		role:            RoleFollower,
		snapshotMeta:    state.Snapshot,
		snapshotData:    snapshot,
		nextIndex:       make(map[string]uint64),
		matchIndex:      make(map[string]uint64),
		waiters:         make(map[uint64]chan applyResult),
		electionResetCh: make(chan struct{}, 1),
		applyNotifyCh:   make(chan struct{}, 1),
		stopCh:          make(chan struct{}),
		stopped:         make(chan struct{}),
	}
	if len(snapshot) > 0 {
		if err := node.stateMachine.Restore(snapshot); err != nil {
			return nil, fmt.Errorf("restore snapshot: %w", err)
		}
		node.commitIndex = node.snapshotMeta.LastIncludedIndex
		node.lastApplied = node.snapshotMeta.LastIncludedIndex
		node.lastSnapshotIndex = node.snapshotMeta.LastIncludedIndex
	}
	return node, nil
}

func (n *Node) Start() {
	go n.electionLoop()
	go n.heartbeatLoop()
	go n.applyLoop()
}

func (n *Node) Stop() error {
	close(n.stopCh)
	<-n.stopped
	return n.transport.Close()
}

func (n *Node) Propose(ctx context.Context, command []byte) ([]byte, error) {
	n.mu.Lock()
	if n.role != RoleLeader {
		n.mu.Unlock()
		return nil, ErrNotLeader
	}
	entry := &pb.LogEntry{
		Index:   n.lastLogIndex() + 1,
		Term:    n.currentTerm,
		Command: append([]byte(nil), command...),
	}
	n.log = append(n.log, entry)
	waiter := make(chan applyResult, 1)
	n.waiters[entry.Index] = waiter
	if err := n.persistLocked(); err != nil {
		n.mu.Unlock()
		return nil, err
	}
	n.matchIndex[n.cfg.NodeID] = entry.Index
	n.nextIndex[n.cfg.NodeID] = entry.Index + 1
	n.mu.Unlock()

	n.broadcastAppendEntries()

	select {
	case result := <-waiter:
		return result.data, result.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (n *Node) RequestVote(ctx context.Context, req *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term < n.currentTerm {
		return &pb.RequestVoteResponse{Term: n.currentTerm, VoteGranted: false}, nil
	}
	if req.Term > n.currentTerm {
		n.becomeFollowerLocked(req.Term, "")
	}
	lastLogIndex := n.lastLogIndex()
	lastLogTerm := n.termAt(lastLogIndex)
	upToDate := req.LastLogTerm > lastLogTerm || (req.LastLogTerm == lastLogTerm && req.LastLogIndex >= lastLogIndex)
	if upToDate && (n.votedFor == "" || n.votedFor == req.CandidateID) {
		n.votedFor = req.CandidateID
		if err := n.persistLocked(); err != nil {
			return nil, err
		}
		n.resetElectionTimer()
		return &pb.RequestVoteResponse{Term: n.currentTerm, VoteGranted: true}, nil
	}
	return &pb.RequestVoteResponse{Term: n.currentTerm, VoteGranted: false}, nil
}

func (n *Node) AppendEntries(ctx context.Context, req *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term < n.currentTerm {
		return &pb.AppendEntriesResponse{Term: n.currentTerm, Success: false, MatchIndex: n.lastLogIndex()}, nil
	}
	if req.Term > n.currentTerm || n.role != RoleFollower {
		n.becomeFollowerLocked(req.Term, req.LeaderID)
	}
	n.leaderID = req.LeaderID
	n.resetElectionTimer()

	if req.PrevLogIndex > n.lastLogIndex() {
		return &pb.AppendEntriesResponse{Term: n.currentTerm, Success: false, MatchIndex: n.lastLogIndex()}, nil
	}
	if req.PrevLogIndex > 0 && n.termAt(req.PrevLogIndex) != req.PrevLogTerm {
		n.truncateLogLocked(req.PrevLogIndex - 1)
		if err := n.persistLocked(); err != nil {
			return nil, err
		}
		return &pb.AppendEntriesResponse{Term: n.currentTerm, Success: false, MatchIndex: n.lastLogIndex()}, nil
	}

	for _, entry := range req.Entries {
		if entry.Index <= n.snapshotMeta.LastIncludedIndex {
			continue
		}
		if entry.Index <= n.lastLogIndex() {
			if n.termAt(entry.Index) == entry.Term {
				continue
			}
			n.truncateLogLocked(entry.Index - 1)
		}
		n.log = append(n.log, cloneLogEntry(entry))
	}
	if req.LeaderCommit > n.commitIndex {
		n.commitIndex = min(req.LeaderCommit, n.lastLogIndex())
		n.notifyApply()
	}
	if err := n.persistLocked(); err != nil {
		return nil, err
	}
	return &pb.AppendEntriesResponse{Term: n.currentTerm, Success: true, MatchIndex: n.lastLogIndex()}, nil
}

func (n *Node) InstallSnapshot(stream pb.RaftService_InstallSnapshotServer) error {
	var chunks []*pb.InstallSnapshotChunk
	for {
		chunk, err := stream.Recv()
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return err
			}
			break
		}
		chunks = append(chunks, chunk)
		if chunk.Done {
			break
		}
	}
	if len(chunks) == 0 {
		return stream.SendAndClose(&pb.InstallSnapshotResponse{Term: n.Term(), Success: false})
	}
	first := chunks[0]
	n.mu.Lock()
	if first.Term < n.currentTerm {
		n.mu.Unlock()
		return stream.SendAndClose(&pb.InstallSnapshotResponse{Term: n.currentTerm, Success: false})
	}
	n.becomeFollowerLocked(first.Term, first.LeaderID)
	n.mu.Unlock()

	var snapshot []byte
	for _, chunk := range chunks {
		snapshot = append(snapshot, chunk.Data...)
	}
	if err := n.stateMachine.Restore(snapshot); err != nil {
		return err
	}

	n.mu.Lock()
	n.snapshotMeta = SnapshotMeta{
		LastIncludedIndex: first.LastIncludedIndex,
		LastIncludedTerm:  first.LastIncludedTerm,
		ShardID:           first.ShardID,
	}
	n.snapshotData = append([]byte(nil), snapshot...)
	n.log = trimLogAfter(n.log, first.LastIncludedIndex)
	n.commitIndex = max(n.commitIndex, first.LastIncludedIndex)
	n.lastApplied = max(n.lastApplied, first.LastIncludedIndex)
	if err := n.persistLocked(); err != nil {
		n.mu.Unlock()
		return err
	}
	if err := n.storage.saveSnapshot(n.snapshotMeta, n.snapshotData); err != nil {
		n.mu.Unlock()
		return err
	}
	n.mu.Unlock()

	return stream.SendAndClose(&pb.InstallSnapshotResponse{Term: n.Term(), Success: true})
}

func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	leaderAddr := ""
	if n.leaderID == n.cfg.NodeID {
		leaderAddr = n.cfg.RaftAddr
	} else {
		leaderAddr = n.cfg.Peers[n.leaderID]
	}
	return Status{
		NodeID:       n.cfg.NodeID,
		ShardID:      n.cfg.ShardID,
		Role:         n.role,
		Term:         n.currentTerm,
		CommitIndex:  n.commitIndex,
		AppliedIndex: n.lastApplied,
		LeaderID:     n.leaderID,
		LeaderAddr:   leaderAddr,
	}
}

func (n *Node) LeaderID() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}

func (n *Node) Term() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm
}

func (n *Node) Role() Role {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.role
}

func (n *Node) LeaderAddr() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.leaderID == n.cfg.NodeID {
		return n.cfg.RaftAddr
	}
	return n.cfg.Peers[n.leaderID]
}

func (n *Node) electionLoop() {
	defer close(n.stopped)
	timer := time.NewTimer(n.randomElectionTimeout())
	defer timer.Stop()
	for {
		select {
		case <-timer.C:
			n.startElection()
			timer.Reset(n.randomElectionTimeout())
		case <-n.electionResetCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(n.randomElectionTimeout())
		case <-n.stopCh:
			return
		}
	}
}

func (n *Node) heartbeatLoop() {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			n.mu.Lock()
			isLeader := n.role == RoleLeader
			n.mu.Unlock()
			if isLeader {
				n.broadcastAppendEntries()
			}
		case <-n.stopCh:
			return
		}
	}
}

func (n *Node) applyLoop() {
	for {
		select {
		case <-n.applyNotifyCh:
			for {
				n.mu.Lock()
				if n.lastApplied >= n.commitIndex {
					n.mu.Unlock()
					break
				}
				n.lastApplied++
				index := n.lastApplied
				entry := n.entryAt(index)
				n.mu.Unlock()

				var result applyResult
				if entry != nil {
					data, err := n.stateMachine.Apply(entry.Command)
					result = applyResult{data: data, err: err}
				}

				n.mu.Lock()
				if waiter, ok := n.waiters[index]; ok {
					waiter <- result
					close(waiter)
					delete(n.waiters, index)
				}
				if err := n.persistLocked(); err != nil {
					n.logger.Error("persist applied index", "error", err)
				}
				n.maybeSnapshotLocked()
				n.mu.Unlock()
			}
		case <-n.stopCh:
			return
		}
	}
}

func (n *Node) startElection() {
	n.mu.Lock()
	if n.role == RoleLeader {
		n.mu.Unlock()
		return
	}
	n.role = RoleCandidate
	n.currentTerm++
	n.votedFor = n.cfg.NodeID
	n.leaderID = ""
	term := n.currentTerm
	lastIndex := n.lastLogIndex()
	lastTerm := n.termAt(lastIndex)
	if err := n.persistLocked(); err != nil {
		n.logger.Error("persist election state", "error", err)
	}
	n.mu.Unlock()

	votes := 1
	majority := len(n.cfg.Peers)/2 + 1
	var wg sync.WaitGroup
	var votesMu sync.Mutex
	for peerID, target := range n.cfg.Peers {
		peerID := peerID
		target := target
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := n.transport.RequestVote(context.Background(), target, &pb.RequestVoteRequest{
				Term:         term,
				CandidateID:  n.cfg.NodeID,
				LastLogIndex: lastIndex,
				LastLogTerm:  lastTerm,
			})
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if resp.Term > n.currentTerm {
				n.becomeFollowerLocked(resp.Term, "")
				return
			}
			if n.role != RoleCandidate || n.currentTerm != term {
				return
			}
			if resp.VoteGranted {
				_ = peerID
				becameLeader := false
				votesMu.Lock()
				votes++
				if votes >= majority {
					n.becomeLeaderLocked()
					becameLeader = true
				}
				votesMu.Unlock()
				if becameLeader {
					go n.broadcastAppendEntries()
				}
			}
		}()
	}
	wg.Wait()
}

func (n *Node) broadcastAppendEntries() {
	n.mu.Lock()
	if n.role != RoleLeader {
		n.mu.Unlock()
		return
	}
	term := n.currentTerm
	leaderCommit := n.commitIndex
	peers := make(map[string]string, len(n.cfg.Peers))
	for id, addr := range n.cfg.Peers {
		peers[id] = addr
	}
	n.mu.Unlock()

	for peerID, target := range peers {
		go func(peerID, target string) {
			n.replicateToPeer(peerID, target, term, leaderCommit)
		}(peerID, target)
	}
}

func (n *Node) replicateToPeer(peerID, target string, term, leaderCommit uint64) {
	n.mu.Lock()
	nextIdx := n.nextIndex[peerID]
	if nextIdx == 0 {
		nextIdx = n.lastLogIndex() + 1
		n.nextIndex[peerID] = nextIdx
	}
	if nextIdx <= n.snapshotMeta.LastIncludedIndex && len(n.snapshotData) > 0 {
		chunks := []*pb.InstallSnapshotChunk{{
			Term:              n.currentTerm,
			LeaderID:          n.cfg.NodeID,
			LastIncludedIndex: n.snapshotMeta.LastIncludedIndex,
			LastIncludedTerm:  n.snapshotMeta.LastIncludedTerm,
			ShardID:           n.cfg.ShardID,
			Data:              append([]byte(nil), n.snapshotData...),
			Done:              true,
		}}
		n.mu.Unlock()
		resp, err := n.transport.InstallSnapshot(context.Background(), target, chunks)
		if err != nil {
			return
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		if resp.Term > n.currentTerm {
			n.becomeFollowerLocked(resp.Term, "")
			return
		}
		n.nextIndex[peerID] = n.snapshotMeta.LastIncludedIndex + 1
		n.matchIndex[peerID] = n.snapshotMeta.LastIncludedIndex
		return
	}
	prevIndex := nextIdx - 1
	prevTerm := n.termAt(prevIndex)
	entries := cloneEntries(n.entriesFrom(nextIdx))
	n.mu.Unlock()

	resp, err := n.transport.AppendEntries(context.Background(), target, &pb.AppendEntriesRequest{
		Term:         term,
		LeaderID:     n.cfg.NodeID,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: leaderCommit,
	})
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if resp.Term > n.currentTerm {
		n.becomeFollowerLocked(resp.Term, "")
		return
	}
	if n.role != RoleLeader || term != n.currentTerm {
		return
	}
	if resp.Success {
		n.matchIndex[peerID] = resp.MatchIndex
		n.nextIndex[peerID] = resp.MatchIndex + 1
		n.advanceCommitLocked()
		return
	}
	if n.nextIndex[peerID] > 1 {
		n.nextIndex[peerID]--
	}
}

func (n *Node) advanceCommitLocked() {
	match := make([]uint64, 0, len(n.matchIndex)+1)
	match = append(match, n.lastLogIndex())
	for peerID := range n.cfg.Peers {
		match = append(match, n.matchIndex[peerID])
	}
	slices.Sort(match)
	quorumIndex := match[len(match)/2]
	if quorumIndex > n.commitIndex && n.termAt(quorumIndex) == n.currentTerm {
		n.commitIndex = quorumIndex
		n.notifyApply()
	}
}

func (n *Node) persistLocked() error {
	return n.storage.saveState(&persistedState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
		Snapshot:    n.snapshotMeta,
		Log:         cloneEntries(n.log),
	})
}

func (n *Node) becomeFollowerLocked(term uint64, leaderID string) {
	n.currentTerm = term
	n.role = RoleFollower
	n.votedFor = ""
	n.leaderID = leaderID
	_ = n.persistLocked()
	n.resetElectionTimer()
}

func (n *Node) becomeLeaderLocked() {
	n.role = RoleLeader
	n.leaderID = n.cfg.NodeID
	lastIndex := n.lastLogIndex()
	for peerID := range n.cfg.Peers {
		n.nextIndex[peerID] = lastIndex + 1
		n.matchIndex[peerID] = 0
	}
	n.matchIndex[n.cfg.NodeID] = lastIndex
	n.nextIndex[n.cfg.NodeID] = lastIndex + 1
}

func (n *Node) maybeSnapshotLocked() {
	if n.commitIndex == 0 {
		return
	}
	entryDelta := n.commitIndex - n.lastSnapshotIndex
	if entryDelta < n.cfg.SnapshotEntryThreshold && int64(len(n.log))*1024 < n.cfg.SnapshotLogBytesThreshold {
		return
	}
	snapshot, err := n.stateMachine.Snapshot()
	if err != nil {
		n.logger.Error("snapshot state machine", "error", err)
		return
	}
	n.snapshotMeta = SnapshotMeta{
		LastIncludedIndex: n.commitIndex,
		LastIncludedTerm:  n.termAt(n.commitIndex),
		ShardID:           n.cfg.ShardID,
	}
	n.snapshotData = snapshot
	n.log = trimLogAfter(n.log, n.commitIndex)
	n.lastSnapshotIndex = n.commitIndex
	if err := n.storage.saveSnapshot(n.snapshotMeta, snapshot); err != nil {
		n.logger.Error("persist snapshot", "error", err)
	}
	if err := n.persistLocked(); err != nil {
		n.logger.Error("persist snapshot metadata", "error", err)
	}
}

func (n *Node) truncateLogLocked(index uint64) {
	if index < n.snapshotMeta.LastIncludedIndex {
		n.log = nil
		return
	}
	cut := int(index - n.snapshotMeta.LastIncludedIndex)
	if cut < 0 {
		cut = 0
	}
	if cut > len(n.log) {
		cut = len(n.log)
	}
	n.log = append([]*pb.LogEntry(nil), n.log[:cut]...)
}

func (n *Node) lastLogIndex() uint64 {
	if len(n.log) == 0 {
		return n.snapshotMeta.LastIncludedIndex
	}
	return n.log[len(n.log)-1].Index
}

func (n *Node) termAt(index uint64) uint64 {
	if index == 0 {
		return 0
	}
	if index == n.snapshotMeta.LastIncludedIndex {
		return n.snapshotMeta.LastIncludedTerm
	}
	offset := int(index - n.snapshotMeta.LastIncludedIndex - 1)
	if offset < 0 || offset >= len(n.log) {
		return 0
	}
	return n.log[offset].Term
}

func (n *Node) entryAt(index uint64) *pb.LogEntry {
	offset := int(index - n.snapshotMeta.LastIncludedIndex - 1)
	if offset < 0 || offset >= len(n.log) {
		return nil
	}
	return cloneLogEntry(n.log[offset])
}

func (n *Node) entriesFrom(index uint64) []*pb.LogEntry {
	offset := int(index - n.snapshotMeta.LastIncludedIndex - 1)
	if offset < 0 {
		offset = 0
	}
	if offset >= len(n.log) {
		return nil
	}
	return n.log[offset:]
}

func (n *Node) resetElectionTimer() {
	select {
	case n.electionResetCh <- struct{}{}:
	default:
	}
}

func (n *Node) notifyApply() {
	select {
	case n.applyNotifyCh <- struct{}{}:
	default:
	}
}

func (n *Node) randomElectionTimeout() time.Duration {
	return time.Duration(300+rand.Intn(300)) * time.Millisecond
}

func cloneEntries(entries []*pb.LogEntry) []*pb.LogEntry {
	out := make([]*pb.LogEntry, 0, len(entries))
	for _, entry := range entries {
		out = append(out, cloneLogEntry(entry))
	}
	return out
}

func cloneLogEntry(entry *pb.LogEntry) *pb.LogEntry {
	if entry == nil {
		return nil
	}
	return &pb.LogEntry{
		Index:   entry.Index,
		Term:    entry.Term,
		Command: append([]byte(nil), entry.Command...),
	}
}

func trimLogAfter(entries []*pb.LogEntry, index uint64) []*pb.LogEntry {
	var out []*pb.LogEntry
	for _, entry := range entries {
		if entry.Index > index {
			out = append(out, cloneLogEntry(entry))
		}
	}
	return out
}
