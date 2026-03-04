package lsm

import "time"

type Record struct {
	Key               string `json:"key"`
	Value             []byte `json:"value"`
	Version           uint64 `json:"version"`
	Tombstone         bool   `json:"tombstone"`
	UpdatedAtUnixNano int64  `json:"updated_at_unix_nano"`
}

func NewRecord(key string, value []byte, version uint64, tombstone bool) Record {
	return Record{
		Key:               key,
		Value:             append([]byte(nil), value...),
		Version:           version,
		Tombstone:         tombstone,
		UpdatedAtUnixNano: time.Now().UnixNano(),
	}
}
