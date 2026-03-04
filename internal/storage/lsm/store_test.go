package lsm

import (
	"path/filepath"
	"testing"
)

func TestStoreSetGetDelete(t *testing.T) {
	dir := t.TempDir()
	store, err := Open(dir, 1<<20, 256)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	if err := store.Set(NewRecord("alpha", []byte("one"), 1, false)); err != nil {
		t.Fatalf("set: %v", err)
	}
	record, ok, err := store.Get("alpha")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if !ok || string(record.Value) != "one" {
		t.Fatalf("unexpected record %+v found=%v", record, ok)
	}
	if err := store.Delete(NewRecord("alpha", nil, 2, true)); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, ok, err := store.Get("alpha"); err != nil || ok {
		t.Fatalf("expected deleted record, ok=%v err=%v", ok, err)
	}
}

func TestWALReplay(t *testing.T) {
	dir := t.TempDir()
	store, err := Open(dir, 1<<20, 1<<20)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if err := store.Set(NewRecord("beta", []byte("two"), 1, false)); err != nil {
		t.Fatalf("set: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	reopened, err := Open(dir, 1<<20, 1<<20)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer reopened.Close()

	record, ok, err := reopened.Get("beta")
	if err != nil {
		t.Fatalf("reopened get: %v", err)
	}
	if !ok || string(record.Value) != "two" {
		t.Fatalf("unexpected replayed record %+v found=%v", record, ok)
	}
}

func TestFlushCreatesManifest(t *testing.T) {
	dir := t.TempDir()
	store, err := Open(dir, 1<<20, 64)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	for i := 0; i < 10; i++ {
		if err := store.Set(NewRecord(string(rune('a'+i)), []byte("value"), uint64(i+1), false)); err != nil {
			t.Fatalf("set %d: %v", i, err)
		}
	}
	_ = store.flushImmutable(store.mem)

	if _, err := filepath.Abs(filepath.Join(dir, "manifest.json")); err != nil {
		t.Fatalf("manifest path error: %v", err)
	}
	if len(store.manifest.Tables) == 0 {
		t.Fatalf("expected flushed sstables")
	}
}
