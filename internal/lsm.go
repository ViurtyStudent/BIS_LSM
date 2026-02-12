package internal

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

const tombstoneValue = "__tombstone__"

type LSMTree struct {
	baseDir  string
	r        int
	c0       int
	memtable map[string]string
	memSize  int
	levels   [][]string
	seq      int
}

func NewLSMTree(baseDir string, r int) (*LSMTree, error) {
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		return nil, err
	}
	return &LSMTree{
		baseDir:  baseDir,
		r:        r,
		c0:       10 * 1024 * 1024,
		memtable: map[string]string{},
		levels:   [][]string{},
		seq:      0,
	}, nil
}

func (t *LSMTree) Insert(key, value string) error {
	if t == nil {
		return fmt.Errorf("lsm tree is nil")
	}
	prev, ok := t.memtable[key]
	if ok {
		t.memSize -= len(key) + len(prev)
	}
	t.memtable[key] = value
	t.memSize += len(key) + len(value)
	if t.memSize >= t.c0 {
		return t.Flush()
	}
	return nil
}

func (t *LSMTree) Get(key string) (string, bool, error) {
	if t == nil {
		return "", false, fmt.Errorf("lsm tree is nil")
	}
	if val, ok := t.memtable[key]; ok {
		if val == tombstoneValue {
			return "", false, nil
		}
		return val, true, nil
	}
	for level := 0; level < len(t.levels); level++ {
		for _, path := range t.levels[level] {
			table, err := OpenSSTable(path)
			if err != nil {
				return "", false, err
			}
			val, ok, err := table.Get(key)
			_ = table.Close()
			if err != nil {
				return "", false, err
			}
			if ok {
				if val == tombstoneValue {
					return "", false, nil
				}
				return val, true, nil
			}
		}
	}
	return "", false, nil
}

func (t *LSMTree) RangeScan(keyFrom, keyTo string) ([]KV, error) {
	if t == nil {
		return nil, fmt.Errorf("lsm tree is nil")
	}
	merged := make(map[string]string)
	for key, value := range t.memtable {
		if key >= keyFrom && key < keyTo {
			merged[key] = value
		}
	}
	for level := 0; level < len(t.levels); level++ {
		for _, path := range t.levels[level] {
			table, err := OpenSSTable(path)
			if err != nil {
				return nil, err
			}
			iter := table.RangeScan(keyFrom, keyTo)
			for {
				entry, ok, err := iter.Next()
				if err != nil {
					_ = table.Close()
					return nil, err
				}
				if !ok {
					break
				}
				if _, exists := merged[entry.Key]; !exists {
					merged[entry.Key] = entry.Value
				}
			}
			_ = table.Close()
		}
	}
	keys := make([]string, 0, len(merged))
	for key := range merged {
		if merged[key] == tombstoneValue {
			continue
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := make([]KV, 0, len(keys))
	for _, key := range keys {
		result = append(result, KV{Key: key, Value: merged[key]})
	}
	return result, nil
}

func (t *LSMTree) Delete(key string) error {
	return t.Insert(key, tombstoneValue)
}

func (t *LSMTree) Flush() error {
	if len(t.memtable) == 0 {
		return nil
	}
	items := make([]KV, 0, len(t.memtable))
	for key, value := range t.memtable {
		items = append(items, KV{Key: key, Value: value})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Key < items[j].Key })
	if len(t.levels) == 0 {
		t.levels = append(t.levels, []string{})
	}
	path := filepath.Join(t.baseDir, fmt.Sprintf("L0_%06d.sst", t.seq))
	t.seq++
	if err := WriteSSTable(path, items); err != nil {
		return err
	}
	t.levels[0] = append([]string{path}, t.levels[0]...)
	t.memtable = map[string]string{}
	t.memSize = 0
	if len(t.levels[0]) > t.r {
		return t.compactLevel(0)
	}
	return nil
}

func (t *LSMTree) compactLevel(level int) error {
	if level >= len(t.levels) || len(t.levels[level]) == 0 {
		return nil
	}
	merged := make(map[string]string)
	for _, path := range t.levels[level] {
		table, err := OpenSSTable(path)
		if err != nil {
			return err
		}
		iter := table.Iterator()
		for {
			entry, ok, err := iter.Next()
			if err != nil {
				_ = table.Close()
				return err
			}
			if !ok {
				break
			}
			if _, exists := merged[entry.Key]; !exists {
				merged[entry.Key] = entry.Value
			}
		}
		_ = table.Close()
	}
	entries := make([]KV, 0, len(merged))
	for key, value := range merged {
		entries = append(entries, KV{Key: key, Value: value})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Key < entries[j].Key })
	for len(t.levels) <= level+1 {
		t.levels = append(t.levels, []string{})
	}
	newPath := filepath.Join(t.baseDir, fmt.Sprintf("L%d_%06d.sst", level+1, t.seq))
	t.seq++
	if err := WriteSSTable(newPath, entries); err != nil {
		return err
	}
	for _, path := range t.levels[level] {
		_ = os.Remove(path)
	}
	t.levels[level] = []string{}
	t.levels[level+1] = append([]string{newPath}, t.levels[level+1]...)
	if len(t.levels[level+1]) > t.r {
		return t.compactLevel(level + 1)
	}
	return nil
}
