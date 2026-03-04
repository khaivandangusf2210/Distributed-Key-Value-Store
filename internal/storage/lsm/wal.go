package lsm

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

type walRecord struct {
	Operation string `json:"operation"`
	Record    Record `json:"record"`
}

type WAL struct {
	mu          sync.Mutex
	dir         string
	segmentSize int64
	currentID   int
	currentFile *os.File
	currentSize int64
}

func OpenWAL(dir string, segmentSize int64) (*WAL, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create wal dir: %w", err)
	}
	segments, err := filepath.Glob(filepath.Join(dir, "*.wal"))
	if err != nil {
		return nil, fmt.Errorf("glob wal segments: %w", err)
	}
	sort.Strings(segments)
	wal := &WAL{dir: dir, segmentSize: segmentSize}
	if len(segments) == 0 {
		if err := wal.rotate(); err != nil {
			return nil, err
		}
		return wal, nil
	}
	last := segments[len(segments)-1]
	file, err := os.OpenFile(last, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open wal segment: %w", err)
	}
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat wal segment: %w", err)
	}
	var id int
	if _, err := fmt.Sscanf(filepath.Base(last), "%06d.wal", &id); err != nil {
		return nil, fmt.Errorf("parse wal segment id: %w", err)
	}
	wal.currentID = id
	wal.currentFile = file
	wal.currentSize = info.Size()
	return wal, nil
}

func (w *WAL) Append(op string, record Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	body, err := json.Marshal(walRecord{Operation: op, Record: record})
	if err != nil {
		return fmt.Errorf("marshal wal record: %w", err)
	}
	buf := make([]byte, 8+len(body))
	binary.BigEndian.PutUint32(buf[0:4], uint32(len(body)))
	binary.BigEndian.PutUint32(buf[4:8], crc32.ChecksumIEEE(body))
	copy(buf[8:], body)
	if w.currentSize+int64(len(buf)) > w.segmentSize {
		if err := w.rotate(); err != nil {
			return err
		}
	}
	if _, err := w.currentFile.Write(buf); err != nil {
		return fmt.Errorf("write wal record: %w", err)
	}
	if err := w.currentFile.Sync(); err != nil {
		return fmt.Errorf("sync wal record: %w", err)
	}
	w.currentSize += int64(len(buf))
	return nil
}

func (w *WAL) Replay() ([]walRecord, error) {
	segments, err := filepath.Glob(filepath.Join(w.dir, "*.wal"))
	if err != nil {
		return nil, fmt.Errorf("glob wal segments: %w", err)
	}
	sort.Strings(segments)
	var out []walRecord
	for _, segment := range segments {
		file, err := os.Open(segment)
		if err != nil {
			return nil, fmt.Errorf("open wal segment %s: %w", segment, err)
		}
		reader := bufio.NewReader(file)
		for {
			header := make([]byte, 8)
			if _, err := io.ReadFull(reader, header); err != nil {
				if err == io.EOF || err == io.ErrUnexpectedEOF {
					break
				}
				_ = file.Close()
				return nil, fmt.Errorf("read wal header: %w", err)
			}
			length := binary.BigEndian.Uint32(header[0:4])
			checksum := binary.BigEndian.Uint32(header[4:8])
			payload := make([]byte, length)
			if _, err := io.ReadFull(reader, payload); err != nil {
				_ = file.Close()
				return nil, fmt.Errorf("read wal payload: %w", err)
			}
			if crc32.ChecksumIEEE(payload) != checksum {
				_ = file.Close()
				return nil, fmt.Errorf("wal checksum mismatch in %s", segment)
			}
			var record walRecord
			if err := json.Unmarshal(payload, &record); err != nil {
				_ = file.Close()
				return nil, fmt.Errorf("decode wal payload: %w", err)
			}
			out = append(out, record)
		}
		_ = file.Close()
	}
	return out, nil
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.currentFile == nil {
		return nil
	}
	return w.currentFile.Close()
}

func (w *WAL) rotate() error {
	if w.currentFile != nil {
		if err := w.currentFile.Close(); err != nil {
			return fmt.Errorf("close wal segment: %w", err)
		}
	}
	w.currentID++
	path := filepath.Join(w.dir, fmt.Sprintf("%06d.wal", w.currentID))
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("create wal segment: %w", err)
	}
	w.currentFile = file
	w.currentSize = 0
	return nil
}
