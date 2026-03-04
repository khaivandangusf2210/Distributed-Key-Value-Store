package sharding

import (
	"testing"

	"distributedkv/internal/config"
)

func TestShardForKeyIsStable(t *testing.T) {
	resolver := NewResolver(&config.ClusterConfig{ShardCount: 2})
	got := resolver.ShardForKey("alpha")
	if got != resolver.ShardForKey("alpha") {
		t.Fatalf("expected stable shard mapping")
	}
}

func TestShardForKeyUsesConfiguredCount(t *testing.T) {
	resolver := NewResolver(&config.ClusterConfig{ShardCount: 2})
	shard := resolver.ShardForKey("beta")
	if shard != "shard-0" && shard != "shard-1" {
		t.Fatalf("unexpected shard %q", shard)
	}
}
