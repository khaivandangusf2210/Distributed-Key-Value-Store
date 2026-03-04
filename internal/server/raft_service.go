package server

import (
	"context"

	pb "distributedkv/proto"
)

func (s *NodeServer) RequestVote(ctx context.Context, req *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	return s.raft.RequestVote(ctx, req)
}

func (s *NodeServer) AppendEntries(ctx context.Context, req *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	return s.raft.AppendEntries(ctx, req)
}

func (s *NodeServer) InstallSnapshot(stream pb.RaftService_InstallSnapshotServer) error {
	return s.raft.InstallSnapshot(stream)
}
