# Distributed Key-Value Store

Portfolio-grade distributed key-value store in Go with:

- gRPC client and inter-node RPCs
- Raft leader election and log replication
- Static sharding across two Raft groups
- Custom LSM-style persistence with WAL, MemTable, SSTables, and compaction
- Docker Compose local-cluster deployment

## Architecture

Each node process owns one shard replica. The local state machine is backed by `internal/storage/lsm`, while consensus and replicated command flow live under `internal/raft`.

- Client API: `KVService`
- Consensus RPCs: `RaftService`
- Cluster discovery and debugging: `AdminService`
- Static shard routing: `fnv64(key) % 2`

Write flow:

1. Client resolves shard ownership from `AdminService`.
2. Request is routed to the shard leader.
3. Leader appends the command to its Raft log.
4. Followers replicate via `AppendEntries`.
5. Once a majority acknowledges, the leader applies the command to the LSM engine and responds.

Read flow:

- `CONSISTENCY_STRONG`: leader only
- `CONSISTENCY_STALE_OK`: local read on any replica

## Storage Layout

The custom storage engine is stored under each node’s data directory:

- `wal/`: length-prefixed WAL segments with CRC32 checksums
- `manifest.json`: SSTable metadata by level
- `sstables/`: immutable sorted files
- `raft/`: Raft term/vote/log state plus snapshot payload

## Repository Layout

- `cmd/server`: storage node binary
- `cmd/kvctl`: CLI
- `internal/raft`: Raft node, persistence, transport
- `internal/storage/lsm`: WAL, MemTable, SSTables, compaction
- `internal/server`: gRPC services and replicated state machine
- `pkg/client`: bootstrap and leader-aware client logic
- `configs/cluster.yaml`: static two-shard, six-node topology
- `deployments/docker-compose.yml`: local demo cluster

## Run Locally

Prerequisites:

- Go 1.22+
- Docker and Docker Compose

Build:

```bash
make build
```

Run a single node directly:

```bash
go run ./cmd/server -config configs/cluster.yaml -node sh0-r1
```

Bring up the local cluster:

```bash
make up
```

For the Compose demo, run `kvctl` inside one of the containers so it can reach the advertised intra-cluster addresses.

Check status:

```bash
docker compose -f deployments/docker-compose.yml exec sh0-r1 kvctl -bootstrap sh0-r1:9001 status
```

Basic CRUD:

```bash
docker compose -f deployments/docker-compose.yml exec sh0-r1 kvctl -bootstrap sh0-r1:9001 put alpha one
docker compose -f deployments/docker-compose.yml exec sh0-r1 kvctl -bootstrap sh0-r1:9001 get alpha
docker compose -f deployments/docker-compose.yml exec sh0-r1 kvctl -bootstrap sh0-r1:9001 delete alpha
```

Scan:

```bash
docker compose -f deployments/docker-compose.yml exec sh0-r1 kvctl -bootstrap sh0-r1:9001 scan a z 100
```

## Demo Flow

1. Start the Compose cluster.
2. Run `kvctl status` against different admin ports and identify leaders.
3. Put and get keys that hash into both shards.
4. Stop one shard leader container.
5. Wait for a new leader election.
6. Re-run writes and reads.
7. Restart the stopped node and verify it catches up.
8. Insert enough keys to trigger flushes and `L0 -> L1` compaction.
9. Keep writing until a snapshot is emitted, then restart a lagging node.

## Notes on Protobuf

The repo contains `.proto` definitions in `proto/`, but this implementation uses handwritten Go service bindings in `proto/*.go` so the codebase remains buildable even when `protoc` is not installed locally.

## Testing

Unit tests exist for:

- shard hashing
- basic LSM durability
- vote handling
- state-machine command application

Run them with:

```bash
make test
```
