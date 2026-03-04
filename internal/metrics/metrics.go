package metrics

import (
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
)

type Registry struct {
	nodeID     string
	shardID    string
	clientRead uint64
	clientWrite uint64
}

func NewRegistry(nodeID, shardID string) *Registry {
	return &Registry{nodeID: nodeID, shardID: shardID}
}

func (r *Registry) ObserveClientRead() {
	atomic.AddUint64(&r.clientRead, 1)
}

func (r *Registry) ObserveClientWrite() {
	atomic.AddUint64(&r.clientWrite, 1)
}

func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		lines := []string{
			"# HELP dkv_client_reads_total Total client reads.",
			"# TYPE dkv_client_reads_total counter",
			fmt.Sprintf("dkv_client_reads_total{node_id=%q,shard_id=%q} %d", r.nodeID, r.shardID, atomic.LoadUint64(&r.clientRead)),
			"# HELP dkv_client_writes_total Total client writes.",
			"# TYPE dkv_client_writes_total counter",
			fmt.Sprintf("dkv_client_writes_total{node_id=%q,shard_id=%q} %d", r.nodeID, r.shardID, atomic.LoadUint64(&r.clientWrite)),
		}
		_, _ = w.Write([]byte(strings.Join(lines, "\n") + "\n"))
	})
}
