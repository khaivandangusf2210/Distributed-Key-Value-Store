package sharding

import (
	"fmt"
	"hash/fnv"

	"distributedkv/internal/config"
	pb "distributedkv/proto"
)

type Resolver struct {
	cluster *config.ClusterConfig
}

func NewResolver(cluster *config.ClusterConfig) *Resolver {
	return &Resolver{cluster: cluster}
}

func (r *Resolver) ShardForKey(key string) string {
	hasher := fnv.New64a()
	_, _ = hasher.Write([]byte(key))
	idx := hasher.Sum64() % uint64(max(1, r.cluster.ShardCount))
	return fmt.Sprintf("shard-%d", idx)
}

func (r *Resolver) NodeForID(nodeID string) *config.NodeConfig {
	for i := range r.cluster.Nodes {
		if r.cluster.Nodes[i].NodeID == nodeID {
			node := r.cluster.Nodes[i]
			return &node
		}
	}
	return nil
}

func (r *Resolver) NodesForShard(shardID string) []config.NodeConfig {
	return r.cluster.NodesByShard(shardID)
}

func (r *Resolver) PeerInfosForShard(shardID string) []*pb.PeerInfo {
	nodes := r.NodesForShard(shardID)
	out := make([]*pb.PeerInfo, 0, len(nodes))
	for _, node := range nodes {
		out = append(out, &pb.PeerInfo{
			NodeID:      node.NodeID,
			ShardID:     node.ShardID,
			RaftAddr:    node.RaftTarget(),
			ClientAddr:  node.ClientTarget(),
			AdminAddr:   node.AdminTarget(),
			MetricsAddr: node.MetricsAddr,
		})
	}
	return out
}

func (r *Resolver) ClusterInfo() []*pb.PeerInfo {
	out := make([]*pb.PeerInfo, 0, len(r.cluster.Nodes))
	for _, node := range r.cluster.Nodes {
		out = append(out, &pb.PeerInfo{
			NodeID:      node.NodeID,
			ShardID:     node.ShardID,
			RaftAddr:    node.RaftTarget(),
			ClientAddr:  node.ClientTarget(),
			AdminAddr:   node.AdminTarget(),
			MetricsAddr: node.MetricsAddr,
		})
	}
	return out
}
