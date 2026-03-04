package admin

import (
	"distributedkv/internal/config"
	pb "distributedkv/proto"
)

func PeerInfo(node config.NodeConfig) *pb.PeerInfo {
	return &pb.PeerInfo{
		NodeID:      node.NodeID,
		ShardID:     node.ShardID,
		RaftAddr:    node.RaftTarget(),
		ClientAddr:  node.ClientTarget(),
		AdminAddr:   node.AdminTarget(),
		MetricsAddr: node.MetricsAddr,
	}
}
