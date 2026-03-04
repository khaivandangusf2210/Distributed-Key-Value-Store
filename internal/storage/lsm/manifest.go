package lsm

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

type SSTableMeta struct {
	ID       uint64 `json:"id"`
	Level    int    `json:"level"`
	Path     string `json:"path"`
	MinKey   string `json:"min_key"`
	MaxKey   string `json:"max_key"`
	Entries  int    `json:"entries"`
	Bloom    []byte `json:"bloom"`
	FileSize int64  `json:"file_size"`
}

type Manifest struct {
	Generation uint64         `json:"generation"`
	NextTableID uint64        `json:"next_table_id"`
	Tables     []*SSTableMeta `json:"tables"`
}

func loadManifest(path string) (*Manifest, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return &Manifest{Generation: 1, NextTableID: 1}, nil
		}
		return nil, fmt.Errorf("read manifest: %w", err)
	}
	manifest := &Manifest{}
	if err := json.Unmarshal(data, manifest); err != nil {
		return nil, fmt.Errorf("parse manifest: %w", err)
	}
	if manifest.NextTableID == 0 {
		manifest.NextTableID = 1
	}
	return manifest, nil
}

func writeManifest(path string, manifest *Manifest) error {
	manifest.Generation++
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal manifest: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create manifest dir: %w", err)
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fmt.Errorf("write manifest temp: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("rename manifest: %w", err)
	}
	return nil
}
