package pb

type Consistency int32

const (
	ConsistencyStrong  Consistency = 0
	ConsistencyStaleOK Consistency = 1
)

type KeyValue struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
}

type KeyValueVersion struct {
	Key     string `json:"key"`
	Value   []byte `json:"value"`
	Version uint64 `json:"version"`
}

type GetRequest struct {
	Key         string      `json:"key"`
	Consistency Consistency `json:"consistency"`
}

type GetResponse struct {
	Value      []byte `json:"value"`
	Found      bool   `json:"found"`
	Version    uint64 `json:"version"`
	LeaderHint string `json:"leader_hint"`
}

type PutRequest struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
}

type PutResponse struct {
	Version    uint64 `json:"version"`
	LeaderHint string `json:"leader_hint"`
}

type DeleteRequest struct {
	Key string `json:"key"`
}

type DeleteResponse struct {
	Deleted    bool   `json:"deleted"`
	LeaderHint string `json:"leader_hint"`
}

type BatchPutRequest struct {
	Items []*KeyValue `json:"items"`
}

type BatchPutResponse struct {
	Versions   []uint64 `json:"versions"`
	LeaderHint string   `json:"leader_hint"`
}

type ScanRequest struct {
	StartKey    string      `json:"start_key"`
	EndKey      string      `json:"end_key"`
	Limit       uint32      `json:"limit"`
	Consistency Consistency `json:"consistency"`
}

type ScanResponse struct {
	Items      []*KeyValueVersion `json:"items"`
	HasMore    bool               `json:"has_more"`
	NextKey    string             `json:"next_key"`
	LeaderHint string             `json:"leader_hint"`
}

type LogEntry struct {
	Index   uint64 `json:"index"`
	Term    uint64 `json:"term"`
	Command []byte `json:"command"`
}

type RequestVoteRequest struct {
	Term         uint64 `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex uint64 `json:"last_log_index"`
	LastLogTerm  uint64 `json:"last_log_term"`
}

type RequestVoteResponse struct {
	Term        uint64 `json:"term"`
	VoteGranted bool   `json:"vote_granted"`
}

type AppendEntriesRequest struct {
	Term         uint64      `json:"term"`
	LeaderID     string      `json:"leader_id"`
	PrevLogIndex uint64      `json:"prev_log_index"`
	PrevLogTerm  uint64      `json:"prev_log_term"`
	Entries      []*LogEntry `json:"entries"`
	LeaderCommit uint64      `json:"leader_commit"`
}

type AppendEntriesResponse struct {
	Term       uint64 `json:"term"`
	Success    bool   `json:"success"`
	MatchIndex uint64 `json:"match_index"`
}

type InstallSnapshotChunk struct {
	Term              uint64 `json:"term"`
	LeaderID          string `json:"leader_id"`
	LastIncludedIndex uint64 `json:"last_included_index"`
	LastIncludedTerm  uint64 `json:"last_included_term"`
	ShardID           string `json:"shard_id"`
	Data              []byte `json:"data"`
	Done              bool   `json:"done"`
}

type InstallSnapshotResponse struct {
	Term    uint64 `json:"term"`
	Success bool   `json:"success"`
}

type PeerInfo struct {
	NodeID      string `json:"node_id"`
	ShardID     string `json:"shard_id"`
	RaftAddr    string `json:"raft_addr"`
	ClientAddr  string `json:"client_addr"`
	AdminAddr   string `json:"admin_addr"`
	MetricsAddr string `json:"metrics_addr"`
}

type ShardInfo struct {
	ShardID  string      `json:"shard_id"`
	Replicas []*PeerInfo `json:"replicas"`
	LeaderID string      `json:"leader_id"`
}

type GetClusterInfoRequest struct{}

type GetClusterInfoResponse struct {
	Nodes  []*PeerInfo  `json:"nodes"`
	Shards []*ShardInfo `json:"shards"`
}

type GetShardMapRequest struct{}

type GetShardMapResponse struct {
	ShardCount uint32       `json:"shard_count"`
	Shards     []*ShardInfo `json:"shards"`
}

type GetNodeStatusRequest struct{}

type GetNodeStatusResponse struct {
	NodeID      string `json:"node_id"`
	ShardID     string `json:"shard_id"`
	Role        string `json:"role"`
	Term        uint64 `json:"term"`
	CommitIndex uint64 `json:"commit_index"`
	AppliedIndex uint64 `json:"applied_index"`
	LeaderID    string `json:"leader_id"`
	LeaderAddr  string `json:"leader_addr"`
}
