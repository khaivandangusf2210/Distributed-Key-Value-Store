package config

import (
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

type ClusterConfig struct {
	ShardCount uint32       `yaml:"shard_count"`
	Nodes      []NodeConfig `yaml:"nodes"`
}

type NodeConfig struct {
	NodeID                    string   `yaml:"node_id"`
	ShardID                   string   `yaml:"shard_id"`
	RaftAddr                  string   `yaml:"raft_addr"`
	AdvertiseRaftAddr         string   `yaml:"advertise_raft_addr"`
	ClientAddr                string   `yaml:"client_addr"`
	AdvertiseClientAddr       string   `yaml:"advertise_client_addr"`
	AdminAddr                 string   `yaml:"admin_addr"`
	AdvertiseAdminAddr        string   `yaml:"advertise_admin_addr"`
	MetricsAddr               string   `yaml:"metrics_addr"`
	DataDir                   string   `yaml:"data_dir"`
	Peers                     []string `yaml:"peers"`
	WALSegmentSize            int64    `yaml:"wal_segment_size"`
	MemTableMaxBytes          int      `yaml:"memtable_max_bytes"`
	SnapshotEntryThreshold    uint64   `yaml:"snapshot_entry_threshold"`
	SnapshotLogBytesThreshold int64    `yaml:"snapshot_log_bytes_threshold"`
}

func LoadCluster(path string) (*ClusterConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	cfg := &ClusterConfig{}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	applyEnvOverrides(cfg)
	return cfg, nil
}

func (c *ClusterConfig) Node(nodeID string) (*NodeConfig, error) {
	for i := range c.Nodes {
		if c.Nodes[i].NodeID == nodeID {
			node := c.Nodes[i]
			if node.WALSegmentSize == 0 {
				node.WALSegmentSize = 64 << 20
			}
			if node.MemTableMaxBytes == 0 {
				node.MemTableMaxBytes = 16 << 20
			}
			if node.SnapshotEntryThreshold == 0 {
				node.SnapshotEntryThreshold = 5000
			}
			if node.SnapshotLogBytesThreshold == 0 {
				node.SnapshotLogBytesThreshold = 64 << 20
			}
			return &node, nil
		}
	}
	return nil, fmt.Errorf("node %q not found", nodeID)
}

func (c *ClusterConfig) NodesByShard(shardID string) []NodeConfig {
	var out []NodeConfig
	for _, node := range c.Nodes {
		if node.ShardID == shardID {
			out = append(out, node)
		}
	}
	return out
}

func applyEnvOverrides(cfg *ClusterConfig) {
	prefix := "DKV_"
	for i := range cfg.Nodes {
		node := &cfg.Nodes[i]
		upper := strings.ToUpper(strings.ReplaceAll(node.NodeID, "-", "_"))
		if value := os.Getenv(prefix + upper + "_DATA_DIR"); value != "" {
			node.DataDir = value
		}
		if value := os.Getenv(prefix + upper + "_RAFT_ADDR"); value != "" {
			node.RaftAddr = value
		}
		if value := os.Getenv(prefix + upper + "_CLIENT_ADDR"); value != "" {
			node.ClientAddr = value
		}
		if value := os.Getenv(prefix + upper + "_ADMIN_ADDR"); value != "" {
			node.AdminAddr = value
		}
		if value := os.Getenv(prefix + upper + "_METRICS_ADDR"); value != "" {
			node.MetricsAddr = value
		}
	}
}

func (n NodeConfig) RaftTarget() string {
	if n.AdvertiseRaftAddr != "" {
		return n.AdvertiseRaftAddr
	}
	return n.RaftAddr
}

func (n NodeConfig) ClientTarget() string {
	if n.AdvertiseClientAddr != "" {
		return n.AdvertiseClientAddr
	}
	return n.ClientAddr
}

func (n NodeConfig) AdminTarget() string {
	if n.AdvertiseAdminAddr != "" {
		return n.AdvertiseAdminAddr
	}
	return n.AdminAddr
}
