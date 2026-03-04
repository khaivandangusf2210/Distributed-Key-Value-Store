package raft

import (
	"context"
	"fmt"
	"sync"
	"time"

	"distributedkv/internal/transport"
	pb "distributedkv/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type GRPCTransport struct {
	mu    sync.Mutex
	conns map[string]*grpc.ClientConn
}

func NewGRPCTransport() *GRPCTransport {
	transport.RegisterCodecs()
	return &GRPCTransport{conns: make(map[string]*grpc.ClientConn)}
}

func (t *GRPCTransport) RequestVote(ctx context.Context, target string, req *pb.RequestVoteRequest) (*pb.RequestVoteResponse, error) {
	client, err := t.client(target)
	if err != nil {
		return nil, err
	}
	callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return client.RequestVote(callCtx, req)
}

func (t *GRPCTransport) AppendEntries(ctx context.Context, target string, req *pb.AppendEntriesRequest) (*pb.AppendEntriesResponse, error) {
	client, err := t.client(target)
	if err != nil {
		return nil, err
	}
	callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return client.AppendEntries(callCtx, req)
}

func (t *GRPCTransport) InstallSnapshot(ctx context.Context, target string, chunks []*pb.InstallSnapshotChunk) (*pb.InstallSnapshotResponse, error) {
	client, err := t.client(target)
	if err != nil {
		return nil, err
	}
	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	stream, err := client.InstallSnapshot(callCtx)
	if err != nil {
		return nil, err
	}
	for _, chunk := range chunks {
		if err := stream.Send(chunk); err != nil {
			return nil, err
		}
	}
	return stream.CloseAndRecv()
}

func (t *GRPCTransport) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	var firstErr error
	for target, conn := range t.conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("close raft conn %s: %w", target, err)
		}
		delete(t.conns, target)
	}
	return firstErr
}

func (t *GRPCTransport) client(target string) (pb.RaftServiceClient, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	conn, ok := t.conns[target]
	if !ok {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		var err error
		conn, err = grpc.DialContext(
			ctx,
			target,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDefaultCallOptions(grpc.ForceCodec(transport.JSONCodec{})),
		)
		if err != nil {
			return nil, fmt.Errorf("dial raft peer %s: %w", target, err)
		}
		t.conns[target] = conn
	}
	return pb.NewRaftServiceClient(conn), nil
}
