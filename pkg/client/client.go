package client

import (
	"context"
	"fmt"
	"strings"
	"time"

	"distributedkv/internal/transport"
	pb "distributedkv/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Client struct {
	bootstrap string
}

func New(bootstrap string) *Client {
	transport.RegisterCodecs()
	return &Client{bootstrap: bootstrap}
}

func (c *Client) Status(ctx context.Context) (*pb.GetNodeStatusResponse, error) {
	conn, err := dial(ctx, c.bootstrap)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	admin := pb.NewAdminServiceClient(conn)
	return admin.GetNodeStatus(ctx, &pb.GetNodeStatusRequest{})
}

func (c *Client) Put(ctx context.Context, key string, value []byte) (*pb.PutResponse, error) {
	target, err := c.resolveClientAddr(ctx, key)
	if err != nil {
		return nil, err
	}
	return withRetry(ctx, target, func(kv pb.KVServiceClient) (*pb.PutResponse, error) {
		return kv.Put(ctx, &pb.PutRequest{Key: key, Value: value})
	})
}

func (c *Client) Get(ctx context.Context, key string, consistency pb.Consistency) (*pb.GetResponse, error) {
	target, err := c.resolveClientAddr(ctx, key)
	if err != nil {
		return nil, err
	}
	return withRetry(ctx, target, func(kv pb.KVServiceClient) (*pb.GetResponse, error) {
		return kv.Get(ctx, &pb.GetRequest{Key: key, Consistency: consistency})
	})
}

func (c *Client) Delete(ctx context.Context, key string) (*pb.DeleteResponse, error) {
	target, err := c.resolveClientAddr(ctx, key)
	if err != nil {
		return nil, err
	}
	return withRetry(ctx, target, func(kv pb.KVServiceClient) (*pb.DeleteResponse, error) {
		return kv.Delete(ctx, &pb.DeleteRequest{Key: key})
	})
}

func (c *Client) Scan(ctx context.Context, start, end string, limit uint32, consistency pb.Consistency) (*pb.ScanResponse, error) {
	target, err := c.resolveClientAddr(ctx, start)
	if err != nil {
		return nil, err
	}
	return withRetry(ctx, target, func(kv pb.KVServiceClient) (*pb.ScanResponse, error) {
		return kv.Scan(ctx, &pb.ScanRequest{
			StartKey:    start,
			EndKey:      end,
			Limit:       limit,
			Consistency: consistency,
		})
	})
}

func (c *Client) resolveClientAddr(ctx context.Context, key string) (string, error) {
	conn, err := dial(ctx, c.bootstrap)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	admin := pb.NewAdminServiceClient(conn)
	shardMap, err := admin.GetShardMap(ctx, &pb.GetShardMapRequest{})
	if err != nil {
		return "", err
	}
	for _, shard := range shardMap.Shards {
		for _, replica := range shard.Replicas {
			if matchesShard(key, shard.ShardID, shardMap.ShardCount) {
				if shard.LeaderID != "" {
					for _, candidate := range shard.Replicas {
						if candidate.NodeID == shard.LeaderID {
							return candidate.ClientAddr, nil
						}
					}
				}
				return replica.ClientAddr, nil
			}
		}
	}
	return c.bootstrap, nil
}

func matchesShard(key, shardID string, shardCount uint32) bool {
	// Keep routing logic in sync with the server-side static resolver.
	hasher := fnv64(key)
	return fmt.Sprintf("shard-%d", hasher%uint64(max(1, shardCount))) == shardID
}

func fnv64(key string) uint64 {
	const prime = uint64(1099511628211)
	hash := uint64(14695981039346656037)
	for i := 0; i < len(key); i++ {
		hash ^= uint64(key[i])
		hash *= prime
	}
	return hash
}

func dial(ctx context.Context, target string) (*grpc.ClientConn, error) {
	dialCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	conn, err := grpc.DialContext(
		dialCtx,
		target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.ForceCodec(transport.JSONCodec{})),
	)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", target, err)
	}
	return conn, nil
}

func withRetry[T any](ctx context.Context, target string, call func(pb.KVServiceClient) (T, error)) (T, error) {
	var zero T
	conn, err := dial(ctx, target)
	if err != nil {
		return zero, err
	}
	defer conn.Close()
	kv := pb.NewKVServiceClient(conn)
	resp, err := call(kv)
	if err == nil {
		return resp, nil
	}
	stat, ok := status.FromError(err)
	if !ok || stat.Code() != codes.FailedPrecondition {
		return zero, err
	}
	leaderHint := parseLeaderHint(stat.Message())
	if leaderHint == "" {
		return zero, err
	}
	retryConn, retryErr := dial(ctx, leaderHint)
	if retryErr != nil {
		return zero, retryErr
	}
	defer retryConn.Close()
	return call(pb.NewKVServiceClient(retryConn))
}

func parseLeaderHint(message string) string {
	prefix := "leader_hint="
	for _, field := range strings.Fields(message) {
		if strings.HasPrefix(field, prefix) {
			return strings.TrimPrefix(field, prefix)
		}
	}
	return ""
}
