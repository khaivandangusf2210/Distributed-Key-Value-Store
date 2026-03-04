package server

import (
	"context"

	"distributedkv/internal/raft"
	pb "distributedkv/proto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *NodeServer) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if !s.authoritativeForKey(req.Key) {
		return nil, status.Errorf(codes.FailedPrecondition, "leader_hint=%s wrong shard", s.redirectHintForKey(req.Key))
	}
	if req.Consistency == pb.ConsistencyStrong && s.raft.Role() != raft.RoleLeader {
		return &pb.GetResponse{LeaderHint: s.clientLeaderAddr()}, status.Errorf(codes.FailedPrecondition, "leader_hint=%s strong reads require leader", s.clientLeaderAddr())
	}
	record, ok, err := s.store.Get(req.Key)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "get key: %v", err)
	}
	if !ok {
		return &pb.GetResponse{Found: false}, nil
	}
	return &pb.GetResponse{
		Found:   true,
		Value:   record.Value,
		Version: record.Version,
	}, nil
}

func (s *NodeServer) Put(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if !s.authoritativeForKey(req.Key) {
		return &pb.PutResponse{LeaderHint: s.redirectHintForKey(req.Key)}, status.Errorf(codes.FailedPrecondition, "leader_hint=%s wrong shard", s.redirectHintForKey(req.Key))
	}
	payload, err := encodeCommand(command{Op: "PUT", Key: req.Key, Value: req.Value})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "encode put: %v", err)
	}
	data, err := s.raft.Propose(ctx, payload)
	if err != nil {
		return &pb.PutResponse{LeaderHint: s.clientLeaderAddr()}, status.Errorf(codes.FailedPrecondition, "leader_hint=%s %v", s.clientLeaderAddr(), err)
	}
	result, err := decodeApplyResult(data)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "decode put result: %v", err)
	}
	s.metrics.ObserveClientWrite()
	return &pb.PutResponse{Version: result.Version, LeaderHint: s.clientLeaderAddr()}, nil
}

func (s *NodeServer) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if !s.authoritativeForKey(req.Key) {
		return &pb.DeleteResponse{LeaderHint: s.redirectHintForKey(req.Key)}, status.Errorf(codes.FailedPrecondition, "leader_hint=%s wrong shard", s.redirectHintForKey(req.Key))
	}
	payload, err := encodeCommand(command{Op: "DELETE", Key: req.Key})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "encode delete: %v", err)
	}
	data, err := s.raft.Propose(ctx, payload)
	if err != nil {
		return &pb.DeleteResponse{LeaderHint: s.clientLeaderAddr()}, status.Errorf(codes.FailedPrecondition, "leader_hint=%s %v", s.clientLeaderAddr(), err)
	}
	result, err := decodeApplyResult(data)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "decode delete result: %v", err)
	}
	s.metrics.ObserveClientWrite()
	return &pb.DeleteResponse{Deleted: result.Deleted, LeaderHint: s.clientLeaderAddr()}, nil
}

func (s *NodeServer) BatchPut(ctx context.Context, req *pb.BatchPutRequest) (*pb.BatchPutResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	items := make([]commandKV, 0, len(req.Items))
	for _, item := range req.Items {
		if !s.authoritativeForKey(item.Key) {
			return &pb.BatchPutResponse{LeaderHint: s.redirectHintForKey(item.Key)}, status.Errorf(codes.FailedPrecondition, "leader_hint=%s wrong shard", s.redirectHintForKey(item.Key))
		}
		items = append(items, commandKV{Key: item.Key, Value: item.Value})
	}
	payload, err := encodeCommand(command{Op: "BATCH_PUT", Items: items})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "encode batch put: %v", err)
	}
	data, err := s.raft.Propose(ctx, payload)
	if err != nil {
		return &pb.BatchPutResponse{LeaderHint: s.clientLeaderAddr()}, status.Errorf(codes.FailedPrecondition, "leader_hint=%s %v", s.clientLeaderAddr(), err)
	}
	result, err := decodeApplyResult(data)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "decode batch put result: %v", err)
	}
	s.metrics.ObserveClientWrite()
	return &pb.BatchPutResponse{Versions: result.Versions, LeaderHint: s.clientLeaderAddr()}, nil
}

func (s *NodeServer) Scan(ctx context.Context, req *pb.ScanRequest) (*pb.ScanResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if req.Consistency == pb.ConsistencyStrong && s.raft.Role() != raft.RoleLeader {
		return &pb.ScanResponse{LeaderHint: s.clientLeaderAddr()}, status.Errorf(codes.FailedPrecondition, "leader_hint=%s strong reads require leader", s.clientLeaderAddr())
	}
	records, hasMore, nextKey, err := s.store.Scan(req.StartKey, req.EndKey, int(req.Limit))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "scan: %v", err)
	}
	items := make([]*pb.KeyValueVersion, 0, len(records))
	for _, record := range records {
		if !s.authoritativeForKey(record.Key) {
			continue
		}
		items = append(items, &pb.KeyValueVersion{
			Key:     record.Key,
			Value:   record.Value,
			Version: record.Version,
		})
	}
	s.metrics.ObserveClientRead()
	return &pb.ScanResponse{Items: items, HasMore: hasMore, NextKey: nextKey}, nil
}

func (s *NodeServer) authoritativeForKey(key string) bool {
	return s.resolver.ShardForKey(key) == s.node.ShardID
}

func (s *NodeServer) redirectHintForKey(key string) string {
	targetShard := s.resolver.ShardForKey(key)
	nodes := s.resolver.NodesForShard(targetShard)
	if len(nodes) == 0 {
		return ""
	}
	return nodes[0].ClientTarget()
}

func (s *NodeServer) clientLeaderAddr() string {
	leaderID := s.raft.LeaderID()
	if leaderID == "" {
		return ""
	}
	if leaderID == s.node.NodeID {
		return s.node.ClientTarget()
	}
	if peer := s.resolver.NodeForID(leaderID); peer != nil {
		return peer.ClientTarget()
	}
	return ""
}
