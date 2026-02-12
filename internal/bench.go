package internal

import (
	"fmt"
	"os"
	"testing"
)

func BenchmarkLSMTree_Insert(b *testing.B) {
	baseDir := "./benchdata_insert"
	_ = os.RemoveAll(baseDir)
	tree, _ := NewLSMTree(baseDir, 4)
	defer os.RemoveAll(baseDir)

	keys := make([]string, b.N)
	for i := 0; i < b.N; i++ {
		keys[i] = fmt.Sprintf("key_%06d", i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = tree.Insert(keys[i], "value")
	}
}

func BenchmarkLSMTree_Get(b *testing.B) {
	baseDir := "./benchdata_get"
	_ = os.RemoveAll(baseDir)
	tree, _ := NewLSMTree(baseDir, 4)
	defer os.RemoveAll(baseDir)

	N := 100_000
	for i := 0; i < N; i++ {
		tree.Insert(fmt.Sprintf("key_%06d", i), "value")
	}
	_ = tree.Flush()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("key_%06d", i%N)
		_, _, _ = tree.Get(key)
	}
}

func BenchmarkLSMTree_RangeScan(b *testing.B) {
	baseDir := "./benchdata_range"
	_ = os.RemoveAll(baseDir)
	tree, _ := NewLSMTree(baseDir, 4)
	defer os.RemoveAll(baseDir)

	N := 100_000
	for i := 0; i < N; i++ {
		tree.Insert(fmt.Sprintf("key_%06d", i), "value")
	}
	_ = tree.Flush()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		from := i % (N - 100)
		to := from + 100
		_, _ = tree.RangeScan(fmt.Sprintf("key_%06d", from), fmt.Sprintf("key_%06d", to))
	}
}
