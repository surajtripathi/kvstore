package kvstore

// store.go ties the WAL to an in-memory map. This is deliberately the
// simplest possible storage engine: O(1) reads and writes, but the
// entire dataset must fit in RAM, and startup time is proportional to
// WAL size (we replay every record ever written).
//
// This last point is exactly the itch that motivates the next project:
// an LSM-tree periodically "compacts" its in-memory state into sorted,
// immutable files on disk (SSTables) so it doesn't have to replay
// forever, and so the dataset can exceed RAM. Watch for that limitation
// here first before jumping to the fix.

import (
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
)

var ErrKeyNotFound = errors.New("key not found")

type Value struct {
	value   string
	deleted bool
}

type SSTable struct {
	index int
	path  string
}
type Store struct {
	mu         sync.RWMutex
	data       map[string]Value
	wal        *WAL
	path       string // path to the WAL file, needed for compaction
	sstableDir string
	sstableSeq int
	sstables   []SSTable
}

var maxMemTableSize = 10

// Open creates or reopens a store at the given WAL path, replaying any
// existing log to rebuild in-memory state before returning.
func Open(path string, sstablePath string) (*Store, error) {
	s := &Store{
		data:       make(map[string]Value),
		path:       path,
		sstables:   make([]SSTable, 0),
		sstableDir: sstablePath,
		sstableSeq: 0,
	}

	err := os.MkdirAll(s.sstableDir, 0o755)
	if err != nil {
		return nil, err
	}

	dirs, err := os.ReadDir(s.sstableDir)
	if err != nil {
		return nil, err
	}
	var maxSeq = -1
	for _, d := range dirs {
		var num int
		_, err := fmt.Sscanf(d.Name(), "sstable-%d.sst", &num)
		if err != nil {
			continue
		} else {
			s.sstables = append(
				s.sstables,
				SSTable{
					index: num,
					path:  fmt.Sprintf("%s/%s", s.sstableDir, d.Name()),
				})
		}
		if num > maxSeq {
			maxSeq = num
		}
	}
	sort.Slice(s.sstables, func(i, j int) bool {
		return s.sstables[i].index < s.sstables[j].index
	})
	//fmt.Println("sstables: ", s.sstables)
	maxSeq++
	s.sstableSeq = maxSeq

	// Recovery: replay the log to reconstruct the map exactly as it was
	// before the process last stopped (cleanly or via crash).
	if err := Replay(path, func(rec walRecord) {
		switch rec.op {
		case opPut:
			s.data[rec.key] = Value{value: rec.value}
		case opDelete:
			s.data[rec.key] = Value{deleted: true}
		}
	}); err != nil {
		return nil, err
	}

	wal, err := OpenWAL(path)
	if err != nil {
		return nil, err
	}
	s.wal = wal

	return s, nil
}

func (s *Store) Put(key, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// WAL first, then apply to memory. If we crash between these two
	// lines, replay will just re-apply the Put - safe, since Put is
	// idempotent. This ordering (log-then-apply) is the core invariant
	// of write-ahead logging.
	if err := s.wal.Append(walRecord{op: opPut, key: key, value: value}); err != nil {
		return err
	}
	s.data[key] = Value{value: value}
	if len(s.data) >= maxMemTableSize {
		err := s.flush()
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) Get(key string) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	val, ok := s.data[key]
	if !ok {
		//println("inside.. reading sstable")
		for i := len(s.sstables) - 1; i >= 0; i-- {
			//println(s.sstables[i])
			table, err := ReadSSTable(s.sstables[i].path)
			if err != nil {
				return "", err
			}
			tempMap := make(map[string]Value)
			for _, v := range table {
				tempMap[v.key] = Value{
					value:   v.value,
					deleted: v.deleted,
				}
			}
			val, ok = tempMap[key]
			if !ok {
				continue
			} else {
				if val.deleted {
					return "", ErrKeyNotFound
				}
				return val.value, nil
			}
		}
		return "", ErrKeyNotFound
	}
	if val.deleted {
		return "", ErrKeyNotFound
	}
	return val.value, nil
}

func (s *Store) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.wal.Append(walRecord{op: opDelete, key: key}); err != nil {
		return err
	}
	s.data[key] = Value{deleted: true}
	if len(s.data) >= maxMemTableSize {
		err := s.flush()
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) flush() error {
	kvPairs := make([]kvPair, len(s.data))
	//fmt.Println(len(s.data))
	var i int = 0
	for k, v := range s.data {
		kvPairs[i] = kvPair{key: k, value: v.value, deleted: v.deleted}
		i++
	}
	sort.Slice(kvPairs, func(i, j int) bool {
		return kvPairs[i].key < kvPairs[j].key
	})
	//fmt.Println(len(kvPairs))
	sstablePath := fmt.Sprintf("%s/sstable-%d.sst", s.sstableDir, s.sstableSeq)
	err := WriteSSTable(sstablePath, kvPairs)
	if err != nil {
		return err
	}
	s.sstables = append(s.sstables, SSTable{index: s.sstableSeq, path: sstablePath})
	err = s.wal.Truncate()
	if err != nil {
		return err
	}
	//fmt.Println("sstable: ", s.sstables)
	s.data = make(map[string]Value)
	s.sstableSeq++
	return nil
}

// Compact rewrites the WAL so it contains only the minimum records
// needed to reconstruct the current state - one Put per live key,
// nothing for deleted or overwritten keys. This bounds recovery time,
// at the cost of a full rewrite. Real systems trigger this
// periodically or once the log grows past some size threshold.
func (s *Store) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	tmpWal, err := OpenWAL(s.path + ".tmp")
	if err != nil {
		return err
	}
	for k, v := range s.data {
		opTypeVal := opPut
		value := v.value
		if v.deleted {
			opTypeVal = opDelete
			value = ""
		}
		if err := tmpWal.AppendNoSync(walRecord{op: opTypeVal, key: k, value: value}); err != nil {
			return err
		}
	}
	err = tmpWal.file.Sync()
	if err != nil {
		return err
	}
	err = os.Rename(s.path+".tmp", s.path)
	if err != nil {
		return err
	}
	oldWal := s.wal
	s.wal = tmpWal
	err = oldWal.Close()
	if err != nil {
		return err
	}
	return nil
}

func (s *Store) Close() error {
	return s.wal.Close()
}
