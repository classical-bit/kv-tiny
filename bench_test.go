package kvtiny

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"
)

func BenchmarkSetNoSync(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench.kv")
	db, err := Open(path, &Options{SyncOnWrite: false})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	val := bytes.Repeat([]byte("a"), 128)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("key-%d", i)
		if err := db.Set(key, val); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSetSync(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench.kv")
	db, err := Open(path, &Options{SyncOnWrite: true})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	val := bytes.Repeat([]byte("a"), 128)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("key-%d", i)
		if err := db.Set(key, val); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGet(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench.kv")
	db, err := Open(path, &Options{SyncOnWrite: false})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	const numKeys = 1000
	val := bytes.Repeat([]byte("x"), 128)
	for i := 0; i < numKeys; i++ {
		if err := db.Set(fmt.Sprintf("key-%d", i), val); err != nil {
			b.Fatal(err)
		}
	}

	keys := make([]string, numKeys)
	for i := 0; i < numKeys; i++ {
		keys[i] = fmt.Sprintf("key-%d", i)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := db.Get(keys[i%numKeys]); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCompact(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench.kv")
	db, err := Open(path, &Options{SyncOnWrite: false})
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()

	val := bytes.Repeat([]byte("z"), 128)
	for round := 0; round < 5; round++ {
		for i := 0; i < 200; i++ {
			if err := db.Set(fmt.Sprintf("key-%d", i), val); err != nil {
				b.Fatal(err)
			}
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := db.Compact(); err != nil {
			b.Fatal(err)
		}
	}
}
