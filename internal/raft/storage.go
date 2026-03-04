package raft

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	pb "distributedkv/proto"
)

type persistedState struct {
	CurrentTerm uint64        `json:"current_term"`
	VotedFor    string        `json:"voted_for"`
	Snapshot    SnapshotMeta  `json:"snapshot"`
	Log         []*pb.LogEntry `json:"log"`
}

type storage struct {
	mu         sync.Mutex
	statePath  string
	snapshotPath string
}

func openStorage(dir string) (*storage, *persistedState, []byte, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, nil, fmt.Errorf("create raft dir: %w", err)
	}
	s := &storage{
		statePath: filepath.Join(dir, "state.json"),
		snapshotPath: filepath.Join(dir, "snapshot.bin"),
	}
	state, err := s.loadState()
	if err != nil {
		return nil, nil, nil, err
	}
	snapshot, err := os.ReadFile(s.snapshotPath)
	if err != nil && !os.IsNotExist(err) {
		return nil, nil, nil, fmt.Errorf("read snapshot: %w", err)
	}
	return s, state, snapshot, nil
}

func (s *storage) loadState() (*persistedState, error) {
	data, err := os.ReadFile(s.statePath)
	if err != nil {
		if os.IsNotExist(err) {
			return &persistedState{}, nil
		}
		return nil, fmt.Errorf("read raft state: %w", err)
	}
	state := &persistedState{}
	if err := json.Unmarshal(data, state); err != nil {
		return nil, fmt.Errorf("parse raft state: %w", err)
	}
	return state, nil
}

func (s *storage) saveState(state *persistedState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal raft state: %w", err)
	}
	tmp := s.statePath + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fmt.Errorf("write raft state temp: %w", err)
	}
	if err := os.Rename(tmp, s.statePath); err != nil {
		return fmt.Errorf("rename raft state: %w", err)
	}
	return nil
}

func (s *storage) saveSnapshot(meta SnapshotMeta, snapshot []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tmp := s.snapshotPath + ".tmp"
	if err := os.WriteFile(tmp, snapshot, 0o644); err != nil {
		return fmt.Errorf("write snapshot temp: %w", err)
	}
	if err := os.Rename(tmp, s.snapshotPath); err != nil {
		return fmt.Errorf("rename snapshot: %w", err)
	}
	_ = meta
	return nil
}
