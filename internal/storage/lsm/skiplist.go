package lsm

import (
	"math/rand"
	"slices"
	"sync"
	"time"
)

const (
	skipListMaxLevel = 12
	skipListP        = 0.25
)

type skipNode struct {
	key     string
	record  Record
	forward []*skipNode
}

type SkipList struct {
	mu       sync.RWMutex
	head     *skipNode
	level    int
	rnd      *rand.Rand
	size     int
	entryLen map[string]int
}

func NewSkipList() *SkipList {
	return &SkipList{
		head:     &skipNode{forward: make([]*skipNode, skipListMaxLevel)},
		level:    1,
		rnd:      rand.New(rand.NewSource(time.Now().UnixNano())),
		entryLen: make(map[string]int),
	}
}

func (s *SkipList) randomLevel() int {
	level := 1
	for level < skipListMaxLevel && s.rnd.Float64() < skipListP {
		level++
	}
	return level
}

func (s *SkipList) Put(record Record) {
	s.mu.Lock()
	defer s.mu.Unlock()

	update := make([]*skipNode, skipListMaxLevel)
	current := s.head
	for i := s.level - 1; i >= 0; i-- {
		for current.forward[i] != nil && current.forward[i].key < record.Key {
			current = current.forward[i]
		}
		update[i] = current
	}
	current = current.forward[0]
	if current != nil && current.key == record.Key {
		s.size -= s.entryLen[record.Key]
		current.record = record
		s.entryLen[record.Key] = approxRecordSize(record)
		s.size += s.entryLen[record.Key]
		return
	}

	level := s.randomLevel()
	if level > s.level {
		for i := s.level; i < level; i++ {
			update[i] = s.head
		}
		s.level = level
	}

	node := &skipNode{
		key:     record.Key,
		record:  record,
		forward: make([]*skipNode, level),
	}
	for i := 0; i < level; i++ {
		node.forward[i] = update[i].forward[i]
		update[i].forward[i] = node
	}
	s.entryLen[record.Key] = approxRecordSize(record)
	s.size += s.entryLen[record.Key]
}

func (s *SkipList) Get(key string) (Record, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	current := s.head
	for i := s.level - 1; i >= 0; i-- {
		for current.forward[i] != nil && current.forward[i].key < key {
			current = current.forward[i]
		}
	}
	current = current.forward[0]
	if current == nil || current.key != key {
		return Record{}, false
	}
	return current.record, true
}

func (s *SkipList) Entries() []Record {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []Record
	current := s.head.forward[0]
	for current != nil {
		out = append(out, current.record)
		current = current.forward[0]
	}
	return out
}

func (s *SkipList) Scan(start, end string, limit int) []Record {
	s.mu.RLock()
	defer s.mu.RUnlock()
	current := s.head
	for i := s.level - 1; i >= 0; i-- {
		for current.forward[i] != nil && current.forward[i].key < start {
			current = current.forward[i]
		}
	}
	current = current.forward[0]
	out := make([]Record, 0, limit)
	for current != nil {
		if end != "" && current.key >= end {
			break
		}
		out = append(out, current.record)
		if limit > 0 && len(out) >= limit {
			break
		}
		current = current.forward[0]
	}
	return out
}

func (s *SkipList) Size() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.size
}

func approxRecordSize(record Record) int {
	return len(record.Key) + len(record.Value) + 32
}

func MergeRecordSets(sets ...[]Record) []Record {
	index := make(map[string]Record)
	for _, set := range sets {
		for _, record := range set {
			current, ok := index[record.Key]
			if !ok || record.Version >= current.Version {
				index[record.Key] = record
			}
		}
	}
	keys := make([]string, 0, len(index))
	for key := range index {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	out := make([]Record, 0, len(keys))
	for _, key := range keys {
		out = append(out, index[key])
	}
	return out
}
