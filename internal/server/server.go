package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"distributedkv/internal/config"
	"distributedkv/internal/metrics"
	"distributedkv/internal/raft"
	"distributedkv/internal/sharding"
	"distributedkv/internal/storage/lsm"
	"distributedkv/internal/transport"
	pb "distributedkv/proto"
	"google.golang.org/grpc"
)

type NodeServer struct {
	pb.KVServiceServer
	pb.RaftServiceServer
	pb.AdminServiceServer

	cluster  *config.ClusterConfig
	node     *config.NodeConfig
	resolver *sharding.Resolver
	store    *lsm.Store
	raft     *raft.Node
	metrics  *metrics.Registry
	logger   *slog.Logger
}

func New(cluster *config.ClusterConfig, node *config.NodeConfig) (*NodeServer, error) {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With(
		"node_id", node.NodeID,
		"shard_id", node.ShardID,
	)
	store, err := lsm.Open(node.DataDir, node.WALSegmentSize, node.MemTableMaxBytes)
	if err != nil {
		return nil, err
	}
	resolver := sharding.NewResolver(cluster)
	transport.RegisterCodecs()
	metricsRegistry := metrics.NewRegistry(node.NodeID, node.ShardID)

	peers := map[string]string{}
	for _, peerID := range node.Peers {
		peer := resolver.NodeForID(peerID)
		if peer == nil {
			return nil, fmt.Errorf("peer %s not found in cluster config", peerID)
		}
		peers[peerID] = peer.RaftTarget()
	}

	server := &NodeServer{
		cluster:  cluster,
		node:     node,
		resolver: resolver,
		store:    store,
		metrics:  metricsRegistry,
		logger:   logger,
	}
	raftNode, err := raft.NewNode(raft.Config{
		NodeID:                    node.NodeID,
		ShardID:                   node.ShardID,
		RaftAddr:                  node.RaftAddr,
		DataDir:                   node.DataDir + "/raft",
		Peers:                     peers,
		SnapshotEntryThreshold:    node.SnapshotEntryThreshold,
		SnapshotLogBytesThreshold: node.SnapshotLogBytesThreshold,
		Logger:                    logger,
	}, server, raft.NewGRPCTransport())
	if err != nil {
		_ = store.Close()
		return nil, err
	}
	server.raft = raftNode
	return server, nil
}

func (s *NodeServer) Run(ctx context.Context) error {
	s.raft.Start()

	clientServer := grpc.NewServer(grpc.ForceServerCodec(transport.JSONCodec{}))
	pb.RegisterKVServiceServer(clientServer, s)
	clientListener, err := net.Listen("tcp", s.node.ClientAddr)
	if err != nil {
		return fmt.Errorf("listen client addr: %w", err)
	}

	adminServer := grpc.NewServer(grpc.ForceServerCodec(transport.JSONCodec{}))
	pb.RegisterAdminServiceServer(adminServer, s)
	adminListener, err := net.Listen("tcp", s.node.AdminAddr)
	if err != nil {
		return fmt.Errorf("listen admin addr: %w", err)
	}

	raftServer := grpc.NewServer(grpc.ForceServerCodec(transport.JSONCodec{}))
	pb.RegisterRaftServiceServer(raftServer, s)
	raftListener, err := net.Listen("tcp", s.node.RaftAddr)
	if err != nil {
		return fmt.Errorf("listen raft addr: %w", err)
	}

	metricsServer := &http.Server{
		Addr:    s.node.MetricsAddr,
		Handler: s.metrics.Handler(),
	}

	errCh := make(chan error, 4)
	go func() { errCh <- clientServer.Serve(clientListener) }()
	go func() { errCh <- adminServer.Serve(adminListener) }()
	go func() { errCh <- raftServer.Serve(raftListener) }()
	go func() { errCh <- metricsServer.ListenAndServe() }()

	signalCtx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	select {
	case <-signalCtx.Done():
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	}

	clientServer.GracefulStop()
	adminServer.GracefulStop()
	raftServer.GracefulStop()
	_ = metricsServer.Shutdown(context.Background())
	if err := s.raft.Stop(); err != nil {
		s.logger.Error("stop raft", "error", err)
	}
	return s.store.Close()
}

func (s *NodeServer) Apply(commandBytes []byte) ([]byte, error) {
	var cmd command
	if err := json.Unmarshal(commandBytes, &cmd); err != nil {
		return nil, fmt.Errorf("decode command: %w", err)
	}

	switch cmd.Op {
	case "PUT":
		version := s.store.LatestVersion(cmd.Key) + 1
		record := lsm.NewRecord(cmd.Key, cmd.Value, version, false)
		if err := s.store.Set(record); err != nil {
			return nil, err
		}
		return json.Marshal(applyResult{Version: version, Record: &record})
	case "DELETE":
		version := s.store.LatestVersion(cmd.Key) + 1
		record := lsm.NewRecord(cmd.Key, nil, version, true)
		if err := s.store.Delete(record); err != nil {
			return nil, err
		}
		return json.Marshal(applyResult{Deleted: true, Version: version, Record: &record})
	case "BATCH_PUT":
		versions := make([]uint64, 0, len(cmd.Items))
		for _, item := range cmd.Items {
			version := s.store.LatestVersion(item.Key) + 1
			record := lsm.NewRecord(item.Key, item.Value, version, false)
			if err := s.store.Set(record); err != nil {
				return nil, err
			}
			versions = append(versions, version)
		}
		return json.Marshal(applyResult{Versions: versions})
	default:
		return nil, fmt.Errorf("unsupported op %q", cmd.Op)
	}
}

func (s *NodeServer) Snapshot() ([]byte, error) {
	return s.store.Snapshot()
}

func (s *NodeServer) Restore(snapshot []byte) error {
	return s.store.Restore(snapshot)
}
