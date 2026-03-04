package lsm

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
)

const dataBlockSize = 4 << 10

type sstableFooter struct {
	IndexOffset int64  `json:"index_offset"`
	Bloom       []byte `json:"bloom"`
	MinKey      string `json:"min_key"`
	MaxKey      string `json:"max_key"`
	Entries     int    `json:"entries"`
}

type tableIndexEntry struct {
	Key    string `json:"key"`
	Offset int64  `json:"offset"`
}

func writeSSTable(dir string, tableID uint64, level int, records []Record) (*SSTableMeta, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create sstable dir: %w", err)
	}
	path := filepath.Join(dir, fmt.Sprintf("sst-%06d-L%d.sst", tableID, level))
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, fmt.Errorf("create sstable: %w", err)
	}
	defer file.Close()

	bloom := NewBloomFilter(4096)
	index := make([]tableIndexEntry, 0, len(records)/8+1)
	writer := bufio.NewWriter(file)
	var offset int64
	for i, record := range records {
		if i%8 == 0 {
			index = append(index, tableIndexEntry{Key: record.Key, Offset: offset})
		}
		bloom.Add(record.Key)
		payload, err := json.Marshal(record)
		if err != nil {
			return nil, fmt.Errorf("marshal sstable record: %w", err)
		}
		header := make([]byte, 4)
		binary.BigEndian.PutUint32(header, uint32(len(payload)))
		if _, err := writer.Write(header); err != nil {
			return nil, fmt.Errorf("write sstable header: %w", err)
		}
		if _, err := writer.Write(payload); err != nil {
			return nil, fmt.Errorf("write sstable payload: %w", err)
		}
		offset += int64(len(header) + len(payload))
	}
	indexOffset := offset
	indexPayload, err := json.Marshal(index)
	if err != nil {
		return nil, fmt.Errorf("marshal sstable index: %w", err)
	}
	indexHeader := make([]byte, 8)
	binary.BigEndian.PutUint64(indexHeader, uint64(len(indexPayload)))
	if _, err := writer.Write(indexHeader); err != nil {
		return nil, fmt.Errorf("write sstable index header: %w", err)
	}
	if _, err := writer.Write(indexPayload); err != nil {
		return nil, fmt.Errorf("write sstable index: %w", err)
	}
	offset += int64(len(indexHeader) + len(indexPayload))

	footer := sstableFooter{
		IndexOffset: indexOffset,
		Bloom:       bloom.Bytes(),
		MinKey:      records[0].Key,
		MaxKey:      records[len(records)-1].Key,
		Entries:     len(records),
	}
	footerPayload, err := json.Marshal(footer)
	if err != nil {
		return nil, fmt.Errorf("marshal sstable footer: %w", err)
	}
	footerHeader := make([]byte, 8)
	binary.BigEndian.PutUint64(footerHeader, uint64(len(footerPayload)))
	if _, err := writer.Write(footerHeader); err != nil {
		return nil, fmt.Errorf("write sstable footer header: %w", err)
	}
	if _, err := writer.Write(footerPayload); err != nil {
		return nil, fmt.Errorf("write sstable footer: %w", err)
	}
	if err := writer.Flush(); err != nil {
		return nil, fmt.Errorf("flush sstable: %w", err)
	}
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat sstable: %w", err)
	}
	return &SSTableMeta{
		ID:       tableID,
		Level:    level,
		Path:     path,
		MinKey:   footer.MinKey,
		MaxKey:   footer.MaxKey,
		Entries:  footer.Entries,
		Bloom:    footer.Bloom,
		FileSize: info.Size(),
	}, nil
}

func readSSTable(meta *SSTableMeta) ([]Record, error) {
	file, err := os.Open(meta.Path)
	if err != nil {
		return nil, fmt.Errorf("open sstable: %w", err)
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	var out []Record
	for {
		header := make([]byte, 4)
		if _, err := io.ReadFull(reader, header); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return out, nil
			}
			return nil, fmt.Errorf("read sstable header: %w", err)
		}
		length := binary.BigEndian.Uint32(header)
		payload := make([]byte, length)
		if _, err := io.ReadFull(reader, payload); err != nil {
			return nil, fmt.Errorf("read sstable payload: %w", err)
		}
		var record Record
		if err := json.Unmarshal(payload, &record); err != nil {
			return nil, fmt.Errorf("decode sstable record: %w", err)
		}
		out = append(out, record)
		if len(out) >= meta.Entries {
			return out, nil
		}
	}
}

func searchSSTable(meta *SSTableMeta, key string) (Record, bool, error) {
	if key < meta.MinKey || key > meta.MaxKey {
		return Record{}, false, nil
	}
	filter := LoadBloomFilter(meta.Bloom)
	if !filter.MightContain(key) {
		return Record{}, false, nil
	}
	records, err := readSSTable(meta)
	if err != nil {
		return Record{}, false, err
	}
	idx := slices.IndexFunc(records, func(record Record) bool { return record.Key == key })
	if idx < 0 {
		return Record{}, false, nil
	}
	return records[idx], true, nil
}
