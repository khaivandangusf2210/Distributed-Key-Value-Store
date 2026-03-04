package server

import (
	"encoding/json"

	"distributedkv/internal/storage/lsm"
)

type command struct {
	Op    string      `json:"op"`
	Key   string      `json:"key,omitempty"`
	Value []byte      `json:"value,omitempty"`
	Items []commandKV `json:"items,omitempty"`
}

type commandKV struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
}

type applyResult struct {
	Found    bool         `json:"found,omitempty"`
	Deleted  bool         `json:"deleted,omitempty"`
	Version  uint64       `json:"version,omitempty"`
	Versions []uint64     `json:"versions,omitempty"`
	Record   *lsm.Record  `json:"record,omitempty"`
	Records  []lsm.Record `json:"records,omitempty"`
}

func encodeCommand(cmd command) ([]byte, error) {
	return json.Marshal(cmd)
}

func decodeApplyResult(data []byte) (*applyResult, error) {
	result := &applyResult{}
	if len(data) == 0 {
		return result, nil
	}
	if err := json.Unmarshal(data, result); err != nil {
		return nil, err
	}
	return result, nil
}
