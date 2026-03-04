package lsm

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
)

type Store struct {
	mu               sync.RWMutex
	dir              string
	walSegmentSize   int64
	mem              *SkipList
	imm              *SkipList
	wal              *WAL
	manifest         *Manifest
	manifestPath     string
	memtableMaxBytes int
	flushCh          chan *SkipList
	closeCh          chan struct{}
	closed           chan struct{}
}

func Open(dir string, walSegmentSize int64, memtableMaxBytes int) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create store dir: %w", err)
	}
	wal, err := OpenWAL(filepath.Join(dir, "wal"), walSegmentSize)
	if err != nil {
		return nil, err
	}
	manifestPath := filepath.Join(dir, "manifest.json")
	manifest, err := loadManifest(manifestPath)
	if err != nil {
		_ = wal.Close()
		return nil, err
	}
	store := &Store{
		dir:              dir,
		walSegmentSize:   walSegmentSize,
		mem:              NewSkipList(),
		wal:              wal,
		manifest:         manifest,
		manifestPath:     manifestPath,
		memtableMaxBytes: memtableMaxBytes,
		flushCh:          make(chan *SkipList, 4),
		closeCh:          make(chan struct{}),
		closed:           make(chan struct{}),
	}
	if err := store.replay(); err != nil {
		_ = wal.Close()
		return nil, err
	}
	go store.flushLoop()
	return store, nil
}

func (s *Store) Get(key string) (Record, bool, error) {
	record, ok, err := s.getLatestRecord(key)
	if err != nil || !ok {
		return Record{}, false, err
	}
	if record.Tombstone {
		return Record{}, false, nil
	}
	return record, true, nil
}

func (s *Store) getLatestRecord(key string) (Record, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if record, ok := s.mem.Get(key); ok {
		return record, true, nil
	}
	if s.imm != nil {
		if record, ok := s.imm.Get(key); ok {
			return record, true, nil
		}
	}
	tables := orderedTables(s.manifest.Tables)
	for _, meta := range tables {
		record, ok, err := searchSSTable(meta, key)
		if err != nil {
			return Record{}, false, err
		}
		if ok {
			return record, true, nil
		}
	}
	return Record{}, false, nil
}

func (s *Store) Set(record Record) error {
	if err := s.wal.Append("SET", record); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mem.Put(record)
	if s.mem.Size() >= s.memtableMaxBytes {
		s.freezeMemtableLocked()
	}
	return nil
}

func (s *Store) Delete(record Record) error {
	if err := s.wal.Append("DELETE", record); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mem.Put(record)
	if s.mem.Size() >= s.memtableMaxBytes {
		s.freezeMemtableLocked()
	}
	return nil
}

func (s *Store) Scan(start, end string, limit int) ([]Record, bool, string, error) {
	s.mu.RLock()
	memEntries := s.mem.Scan(start, end, 0)
	var immEntries []Record
	if s.imm != nil {
		immEntries = s.imm.Scan(start, end, 0)
	}
	tableMetas := append([]*SSTableMeta(nil), s.manifest.Tables...)
	s.mu.RUnlock()

	var tableSets [][]Record
	for _, meta := range orderedTables(tableMetas) {
		records, err := readSSTable(meta)
		if err != nil {
			return nil, false, "", err
		}
		var filtered []Record
		for _, record := range records {
			if record.Key < start {
				continue
			}
			if end != "" && record.Key >= end {
				continue
			}
			filtered = append(filtered, record)
		}
		tableSets = append(tableSets, filtered)
	}
	merged := MergeRecordSets(append([][]Record{memEntries, immEntries}, tableSets...)...)
	filtered := merged[:0]
	for _, record := range merged {
		if !record.Tombstone {
			filtered = append(filtered, record)
		}
	}
	if limit <= 0 || len(filtered) <= limit {
		return filtered, false, "", nil
	}
	nextKey := filtered[limit].Key
	return filtered[:limit], true, nextKey, nil
}

func (s *Store) LatestVersion(key string) uint64 {
	record, ok, err := s.getLatestRecord(key)
	if err != nil || !ok {
		return 0
	}
	return record.Version
}

func (s *Store) Snapshot() ([]byte, error) {
	records, err := s.allRecords()
	if err != nil {
		return nil, err
	}
	return json.Marshal(records)
}

func (s *Store) Restore(snapshot []byte) error {
	var records []Record
	if err := json.Unmarshal(snapshot, &records); err != nil {
		return fmt.Errorf("decode snapshot: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.wal.Close(); err != nil {
		return fmt.Errorf("close wal for restore: %w", err)
	}
	_ = os.RemoveAll(filepath.Join(s.dir, "wal"))
	_ = os.RemoveAll(filepath.Join(s.dir, "sstables"))
	_ = os.Remove(s.manifestPath)
	wal, err := OpenWAL(filepath.Join(s.dir, "wal"), s.walSegmentSize)
	if err != nil {
		return fmt.Errorf("reopen wal for restore: %w", err)
	}
	s.wal = wal
	s.manifest = &Manifest{Generation: 1, NextTableID: 1}
	if err := writeManifest(s.manifestPath, s.manifest); err != nil {
		return err
	}
	s.mem = NewSkipList()
	s.imm = nil
	for _, record := range records {
		s.mem.Put(record)
		if err := s.wal.Append("RESTORE", record); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) Close() error {
	close(s.closeCh)
	<-s.closed
	return s.wal.Close()
}

func (s *Store) TableStats() map[int]int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	stats := map[int]int{}
	for _, table := range s.manifest.Tables {
		stats[table.Level]++
	}
	return stats
}

func (s *Store) allRecords() ([]Record, error) {
	s.mu.RLock()
	memEntries := s.mem.Entries()
	var immEntries []Record
	if s.imm != nil {
		immEntries = s.imm.Entries()
	}
	tableMetas := append([]*SSTableMeta(nil), s.manifest.Tables...)
	s.mu.RUnlock()

	var tableSets [][]Record
	for _, meta := range orderedTables(tableMetas) {
		records, err := readSSTable(meta)
		if err != nil {
			return nil, err
		}
		tableSets = append(tableSets, records)
	}
	return MergeRecordSets(append([][]Record{memEntries, immEntries}, tableSets...)...), nil
}

func (s *Store) replay() error {
	records, err := s.wal.Replay()
	if err != nil {
		return err
	}
	for _, item := range records {
		s.mem.Put(item.Record)
	}
	return nil
}

func (s *Store) freezeMemtableLocked() {
	if s.imm != nil {
		return
	}
	s.imm = s.mem
	s.mem = NewSkipList()
	select {
	case s.flushCh <- s.imm:
	default:
	}
}

func (s *Store) flushLoop() {
	defer close(s.closed)
	for {
		select {
		case imm := <-s.flushCh:
			if imm != nil {
				_ = s.flushImmutable(imm)
			}
		case <-s.closeCh:
			return
		}
	}
}

func (s *Store) flushImmutable(imm *SkipList) error {
	records := imm.Entries()
	if len(records) == 0 {
		s.mu.Lock()
		if s.imm == imm {
			s.imm = nil
		}
		s.mu.Unlock()
		return nil
	}
	slices.SortFunc(records, func(a, b Record) int {
		switch {
		case a.Key < b.Key:
			return -1
		case a.Key > b.Key:
			return 1
		default:
			return 0
		}
	})

	s.mu.Lock()
	tableID := s.manifest.NextTableID
	s.manifest.NextTableID++
	s.mu.Unlock()

	meta, err := writeSSTable(filepath.Join(s.dir, "sstables"), tableID, 0, records)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.manifest.Tables = append(s.manifest.Tables, meta)
	if err := writeManifest(s.manifestPath, s.manifest); err != nil {
		s.mu.Unlock()
		return err
	}
	if s.imm == imm {
		s.imm = nil
	}
	s.mu.Unlock()
	return s.compactIfNeeded()
}

func (s *Store) compactIfNeeded() error {
	s.mu.Lock()
	l0 := make([]*SSTableMeta, 0)
	l1 := make([]*SSTableMeta, 0)
	for _, table := range s.manifest.Tables {
		if table.Level == 0 {
			l0 = append(l0, table)
		} else {
			l1 = append(l1, table)
		}
	}
	if len(l0) <= 4 {
		s.mu.Unlock()
		return nil
	}
	tableID := s.manifest.NextTableID
	s.manifest.NextTableID++
	s.mu.Unlock()

	var all [][]Record
	for _, table := range append(l0, l1...) {
		records, err := readSSTable(table)
		if err != nil {
			return err
		}
		all = append(all, records)
	}
	merged := MergeRecordSets(all...)
	slices.SortFunc(merged, func(a, b Record) int {
		switch {
		case a.Key < b.Key:
			return -1
		case a.Key > b.Key:
			return 1
		default:
			return 0
		}
	})
	meta, err := writeSSTable(filepath.Join(s.dir, "sstables"), tableID, 1, merged)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	var kept []*SSTableMeta
	for _, table := range s.manifest.Tables {
		if table.Level == 0 || table.Level == 1 {
			_ = os.Remove(table.Path)
			continue
		}
		kept = append(kept, table)
	}
	kept = append(kept, meta)
	s.manifest.Tables = kept
	return writeManifest(s.manifestPath, s.manifest)
}

func orderedTables(tables []*SSTableMeta) []*SSTableMeta {
	cloned := append([]*SSTableMeta(nil), tables...)
	slices.SortFunc(cloned, func(a, b *SSTableMeta) int {
		if a.Level != b.Level {
			return a.Level - b.Level
		}
		switch {
		case a.ID > b.ID:
			return -1
		case a.ID < b.ID:
			return 1
		default:
			return 0
		}
	})
	return cloned
}
