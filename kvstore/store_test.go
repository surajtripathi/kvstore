package kvstore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func TestPutGetDelete(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")
	s, err := Open(path, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := s.Put("foo", "bar"); err != nil {
		t.Fatal(err)
	}
	val, err := s.Get("foo")
	if err != nil || val != "bar" {
		t.Fatalf("got (%q, %v), want (bar, nil)", val, err)
	}

	if err := s.Delete("foo"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get("foo"); err != ErrKeyNotFound {
		t.Fatalf("expected ErrKeyNotFound, got %v", err)
	}
}

// TestRecovery simulates a clean process restart: write some data,
// close the store, reopen it, and confirm the state survived by being
// replayed from the WAL.
func TestRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")

	s1, err := Open(path, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s1.Put("a", "1")
	s1.Put("b", "2")
	s1.Delete("a")
	s1.Close()

	s2, err := Open(path, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	if _, err := s2.Get("a"); err != ErrKeyNotFound {
		t.Fatalf("expected a to be deleted, got err=%v", err)
	}
	val, err := s2.Get("b")
	if err != nil || val != "2" {
		t.Fatalf("got (%q, %v), want (2, nil)", val, err)
	}
}

// TestTornWriteRecovery simulates a crash mid-append by manually
// truncating the WAL file so the last record is incomplete, then
// checks that Replay discards the partial record instead of erroring
// or corrupting earlier state.
func TestTornWriteRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")

	s1, err := Open(path, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s1.Put("good", "value")
	s1.Close()

	// Append a well-formed record, then chop off its last few bytes to
	// simulate a crash partway through the fsync'd write.
	full := encodeRecord(walRecord{op: opPut, key: "bad", value: "value"})
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	f.Write(full[:len(full)-3]) // torn: last 3 bytes missing
	f.Close()

	s2, err := Open(path, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	val, err := s2.Get("good")
	if err != nil || val != "value" {
		t.Fatalf("good record lost after torn write: got (%q, %v)", val, err)
	}
	if _, err := s2.Get("bad"); err != ErrKeyNotFound {
		t.Fatalf("torn record should not have been applied, got err=%v", err)
	}
}

func TestCompact(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.wal")

	s, err := Open(path, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	// Write the same key many times plus some deletes - compaction
	// should collapse all of this history down to just the live state.
	for i := 0; i < 100; i++ {
		s.Put("k", "v0")
	}
	s.Put("k", "final")
	s.Put("temp", "x")
	s.Delete("temp")

	beforeInfo, _ := os.Stat(path)

	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}

	afterInfo, _ := os.Stat(path)
	if afterInfo.Size() >= beforeInfo.Size() {
		t.Fatalf("expected compaction to shrink WAL: before=%d after=%d",
			beforeInfo.Size(), afterInfo.Size())
	}

	val, err := s.Get("k")
	if err != nil || val != "final" {
		t.Fatalf("got (%q, %v), want (final, nil)", val, err)
	}

	s.Close()

	// Reopen to make sure compaction didn't break recovery.
	s2, err := Open(path, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	val, err = s2.Get("k")
	if err != nil || val != "final" {
		t.Fatalf("after reopen: got (%q, %v), want (final, nil)", val, err)
	}
}

func TestSSTableOrderingBeyondTenFiles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.wal")
	s, err := Open(path, dir)
	if err != nil {
		t.Fatal(err)
	}
	total := 130
	//(for i in $(seq 1 100); do echo "put key$i value$i"; done)
	index := 0
	for index = range total - 20 {
		err := s.Put(fmt.Sprintf("key-%d", index), fmt.Sprintf("value-%d", index))
		if err != nil {
			t.Fatal(err)
		}
	}
	deleteKey := fmt.Sprintf("key-%d", index-40)
	index++
	updateKey := fmt.Sprintf("key-%d", index-40)
	updatedValue := "iAmUpdated"
	index++
	err = s.Delete(deleteKey)
	if err != nil {
		t.Fatal(err)
	}
	err = s.Put(updateKey, updatedValue)
	if err != nil {
		t.Fatal(err)
	}

	for ; index < total; index++ {
		err := s.Put(fmt.Sprintf("key-%d", index), fmt.Sprintf("value-%d", index))
		if err != nil {
			t.Fatal(err)
		}
	}

	if s.sstableSeq != total/maxMemTableSize {
		t.Fatalf("sstableSeq = %d, want %d", s.sstableSeq, 15)
	}
	if len(s.sstables) != total/maxMemTableSize {
		t.Fatalf("len(s.sstables) = %d, want %d", len(s.sstables), total/maxMemTableSize)
	}

	_, err = s.Get(deleteKey)
	if !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("expected ErrKeyNotFound, got %v", err)
	}

	// close/open the store to take effect the lexical sorting
	err = s.Close()
	if err != nil {
		t.Fatalf("close failed: %v", err)
	}
	s, err = Open(path, dir)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	newValue, err := s.Get(updateKey)
	if newValue != updatedValue {
		t.Fatalf("got %q, want %q", newValue, updatedValue)
	}

}
