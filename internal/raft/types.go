package raft

import (
	"context"
	"log/slog"

	pb "distributedkv/proto"
)

type Role string

const (
	RoleFollower  Role = "follower"
	RoleCandidate Role = "candidate"
	RoleLeader    Role = "leader"
)

type StateMachine interface {
	Apply([]byte) ([]byte, error)
	Snapshot() ([]byte, error)
	Restore([]byte) error
}

type PeerTransport interface {
	RequestVote(ctx context.Context, target string, req *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error)
	AppendEntries(ctx context.Context, target string, req *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error)
	InstallSnapshot(ctx context.Context, target string, chunks []*pb.InstallSnapshotChunk) (*pb.InstallSnapshotResponse, error)
	Close() error
}

type Config struct {
	NodeID                    string
	ShardID                   string
	RaftAddr                  string
	DataDir                   string
	Peers                     map[string]string
	SnapshotEntryThreshold    uint64
	SnapshotLogBytesThreshold int64
	Logger                    *slog.Logger
}

type SnapshotMeta struct {
	LastIncludedIndex uint64 `json:"last_included_index"`
	LastIncludedTerm  uint64 `json:"last_included_term"`
	ShardID           string `json:"shard_id"`
}

type Status struct {
	NodeID      string
	ShardID     string
	Role        Role
	Term        uint64
	CommitIndex uint64
	AppliedIndex uint64
	LeaderID    string
	LeaderAddr  string
}
