package raft

import (
	"context"
	"testing"

	pb "distributedkv/proto"
)

type fakeStateMachine struct{}

func (fakeStateMachine) Apply(data []byte) ([]byte, error) { return data, nil }
func (fakeStateMachine) Snapshot() ([]byte, error)         { return []byte("snapshot"), nil }
func (fakeStateMachine) Restore([]byte) error              { return nil }

type fakeTransport struct{}

func (fakeTransport) RequestVote(context.Context, string, *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	return &pb.RequestVoteResponse{Term: 1, VoteGranted: true}, nil
}
func (fakeTransport) AppendEntries(context.Context, string, *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	return &pb.AppendEntriesResponse{Term: 1, Success: true, MatchIndex: 1}, nil
}
func (fakeTransport) InstallSnapshot(context.Context, string, []*pb.InstallSnapshotChunk) (*pb.InstallSnapshotResponse, error) {
	return &pb.InstallSnapshotResponse{Term: 1, Success: true}, nil
}
func (fakeTransport) Close() error { return nil }

func TestRequestVoteGrantsForUpToDateCandidate(t *testing.T) {
	node, err := NewNode(Config{
		NodeID:                    "n1",
		ShardID:                   "shard-0",
		DataDir:                   t.TempDir(),
		Peers:                     map[string]string{},
		SnapshotEntryThreshold:    5000,
		SnapshotLogBytesThreshold: 64 << 20,
	}, fakeStateMachine{}, fakeTransport{})
	if err != nil {
		t.Fatalf("new node: %v", err)
	}
	resp, err := node.RequestVote(context.Background(), &pb.RequestVoteRequest{
		Term:         1,
		CandidateID:  "n2",
		LastLogIndex: 0,
		LastLogTerm:  0,
	})
	if err != nil {
		t.Fatalf("request vote: %v", err)
	}
	if !resp.VoteGranted {
		t.Fatalf("expected vote to be granted")
	}
}
