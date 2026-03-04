package server

import (
	"context"

	pb "distributedkv/proto"
)

func (s *NodeServer) GetClusterInfo(context.Context, *pb.GetClusterInfoRequest) (*pb.GetClusterInfoResponse, error) {
	return &pb.GetClusterInfoResponse{
		Nodes:  s.resolver.ClusterInfo(),
		Shards: s.shardInfos(),
	}, nil
}

func (s *NodeServer) GetShardMap(context.Context, *pb.GetShardMapRequest) (*pb.GetShardMapResponse, error) {
	return &pb.GetShardMapResponse{
		ShardCount: s.cluster.ShardCount,
		Shards:     s.shardInfos(),
	}, nil
}

func (s *NodeServer) GetNodeStatus(context.Context, *pb.GetNodeStatusRequest) (*pb.GetNodeStatusResponse, error) {
	status := s.raft.Status()
	return &pb.GetNodeStatusResponse{
		NodeID:       status.NodeID,
		ShardID:      status.ShardID,
		Role:         string(status.Role),
		Term:         status.Term,
		CommitIndex:  status.CommitIndex,
		AppliedIndex: status.AppliedIndex,
		LeaderID:     status.LeaderID,
		LeaderAddr:   s.clientLeaderAddr(),
	}, nil
}

func (s *NodeServer) shardInfos() []*pb.ShardInfo {
	shards := map[string]*pb.ShardInfo{}
	for _, node := range s.cluster.Nodes {
		info, ok := shards[node.ShardID]
		if !ok {
			info = &pb.ShardInfo{
				ShardID:  node.ShardID,
				Replicas: s.resolver.PeerInfosForShard(node.ShardID),
			}
			shards[node.ShardID] = info
		}
		if node.ShardID == s.node.ShardID {
			info.LeaderID = s.raft.LeaderID()
		}
	}
	out := make([]*pb.ShardInfo, 0, len(shards))
	for _, info := range shards {
		out = append(out, info)
	}
	return out
}
