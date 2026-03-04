package server

import (
	"testing"

	"distributedkv/internal/config"
)

func TestApplyPutAndDelete(t *testing.T) {
	cluster := &config.ClusterConfig{
		ShardCount: 1,
		Nodes: []config.NodeConfig{{
			NodeID:                    "n1",
			ShardID:                   "shard-0",
			RaftAddr:                  "127.0.0.1:7001",
			ClientAddr:                "127.0.0.1:8001",
			AdminAddr:                 "127.0.0.1:9001",
			MetricsAddr:               "127.0.0.1:10001",
			DataDir:                   t.TempDir(),
			Peers:                     nil,
			WALSegmentSize:            1 << 20,
			MemTableMaxBytes:          1 << 20,
			SnapshotEntryThreshold:    5000,
			SnapshotLogBytesThreshold: 64 << 20,
		}},
	}
	node, err := cluster.Node("n1")
	if err != nil {
		t.Fatalf("cluster node: %v", err)
	}
	server, err := New(cluster, node)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	defer server.store.Close()

	putPayload, _ := encodeCommand(command{Op: "PUT", Key: "alpha", Value: []byte("one")})
	if _, err := server.Apply(putPayload); err != nil {
		t.Fatalf("apply put: %v", err)
	}
	deletePayload, _ := encodeCommand(command{Op: "DELETE", Key: "alpha"})
	if _, err := server.Apply(deletePayload); err != nil {
		t.Fatalf("apply delete: %v", err)
	}
}
