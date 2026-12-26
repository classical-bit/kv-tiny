package kvtiny

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func openTestDB(t *testing.T, opts *Options) (*DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.kv")
	db, err := Open(path, opts)
	if err != nil {
		t.Fatalf("Open(%q) failed: %v", path, err)
	}
	t.Cleanup(func() {
		_ = db.Close()
	})
	return db, path
}

func TestBasicCRUDAndPersistence(t *testing.T) {
	db, path := openTestDB(t, nil)

	if err := db.Set("alpha", []byte("one")); err != nil {
		t.Fatalf("Set failed: %v", err)
	}
	if err := db.Set("beta", []byte("two")); err != nil {
		t.Fatalf("Set failed: %v", err)
	}
	if err := db.Set("empty", []byte{}); err != nil {
		t.Fatalf("Set empty value failed: %v", err)
	}

	got, err := db.Get("alpha")
	if err != nil || !bytes.Equal(got, []byte("one")) {
		t.Fatalf("Get(alpha) = (%q, %v), want (\"one\", nil)", got, err)
	}

	// Empty live value must be distinguishable from ErrKeyNotFound.
	got, err = db.Get("empty")
	if err != nil || len(got) != 0 {
		t.Fatalf("Get(empty) = (%q, %v), want (\"\", nil)", got, err)
	}

	// Overwrite existing key.
	if err := db.Set("alpha", []byte("updated")); err != nil {
		t.Fatalf("overwrite Set failed: %v", err)
	}

	// Delete existing key and non-existing key.
	if err := db.Delete("beta"); err != nil {
		t.Fatalf("Delete(beta) failed: %v", err)
	}
	if err := db.Delete("missing"); err != nil {
		t.Fatalf("Delete(missing) should be no-op, got: %v", err)
	}

	if _, err := db.Get("beta"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("Get(beta) err = %v, want ErrKeyNotFound", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen and verify recovered state.
	reopened, err := Open(path, &Options{SyncOnWrite: true, VerifyOnRead: true})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer reopened.Close()

	got, err = reopened.Get("alpha")
	if err != nil || !bytes.Equal(got, []byte("updated")) {
		t.Fatalf("reopened Get(alpha) = (%q, %v), want (\"updated\", nil)", got, err)
	}
	got, err = reopened.Get("empty")
	if err != nil || len(got) != 0 {
		t.Fatalf("reopened Get(empty) = (%q, %v), want (\"\", nil)", got, err)
	}
	if _, err := reopened.Get("beta"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("reopened Get(beta) err = %v, want ErrKeyNotFound", err)
	}
}

func TestValidationAndClosedErrors(t *testing.T) {
	db, _ := openTestDB(t, nil)

	if err := db.Set("", []byte("v")); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("Set empty key err = %v, want ErrEmptyKey", err)
	}
	if _, err := db.Get(""); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("Get empty key err = %v, want ErrEmptyKey", err)
	}
	if err := db.Delete(""); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("Delete empty key err = %v, want ErrEmptyKey", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := db.Close(); !errors.Is(err, ErrClosed) {
		t.Fatalf("double Close err = %v, want ErrClosed", err)
	}
	if err := db.Set("k", []byte("v")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Set after Close err = %v, want ErrClosed", err)
	}
	if _, err := db.Get("k"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get after Close err = %v, want ErrClosed", err)
	}
	if err := db.Delete("k"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Delete after Close err = %v, want ErrClosed", err)
	}
	if err := db.Compact(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Compact after Close err = %v, want ErrClosed", err)
	}
	if _, err := db.Stats(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Stats after Close err = %v, want ErrClosed", err)
	}
}

func TestRecoverTruncatedHeader(t *testing.T) {
	db, path := openTestDB(t, nil)
	if err := db.Set("k1", []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	validSize := fileSize(t, path)

	// Simulate a crash mid-header (only 7 bytes written).
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{1, 2, 3, 4, 5, 6, 7}); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	reopened, err := Open(path, nil)
	if err != nil {
		t.Fatalf("Open after torn header failed: %v", err)
	}
	defer reopened.Close()

	st, err := reopened.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.TruncatedBytes != 7 {
		t.Fatalf("TruncatedBytes = %d, want 7", st.TruncatedBytes)
	}
	if got := fileSize(t, path); got != validSize {
		t.Fatalf("file size after recovery = %d, want %d", got, validSize)
	}

	val, err := reopened.Get("k1")
	if err != nil || !bytes.Equal(val, []byte("v1")) {
		t.Fatalf("Get(k1) = (%q, %v), want (\"v1\", nil)", val, err)
	}

	// Ensure subsequent writes append cleanly after truncation.
	if err := reopened.Set("k2", []byte("v2")); err != nil {
		t.Fatalf("Set(k2) after recovery failed: %v", err)
	}
}

func TestRecoverTruncatedPayload(t *testing.T) {
	db, path := openTestDB(t, nil)
	if err := db.Set("stable", []byte("data")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	validSize := fileSize(t, path)
	partial := encodeRecord(12345, flagPut, []byte("torn"), []byte("this-payload-was-cut-short"))
	partial = partial[:len(partial)-10]

	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(partial); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()

	reopened, err := Open(path, nil)
	if err != nil {
		t.Fatalf("Open after torn payload failed: %v", err)
	}
	defer reopened.Close()

	if got := fileSize(t, path); got != validSize {
		t.Fatalf("file size after recovery = %d, want %d", got, validSize)
	}
	if _, err := reopened.Get("torn"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("torn key should not exist, got err=%v", err)
	}
	val, err := reopened.Get("stable")
	if err != nil || !bytes.Equal(val, []byte("data")) {
		t.Fatalf("Get(stable) = (%q, %v), want (\"data\", nil)", val, err)
	}
}

func TestRecoverCorruptTrailingCRC(t *testing.T) {
	db, path := openTestDB(t, nil)
	if err := db.Set("good", []byte("keep")); err != nil {
		t.Fatal(err)
	}
	validSize := fileSize(t, path)
	if err := db.Set("bad", []byte("corrupt-me")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Flip the last byte in the trailing record.
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xFF
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(path, nil)
	if err != nil {
		t.Fatalf("Open after trailing CRC corruption failed: %v", err)
	}
	defer reopened.Close()

	if got := fileSize(t, path); got != validSize {
		t.Fatalf("file size after recovery = %d, want %d", got, validSize)
	}
	if _, err := reopened.Get("bad"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("corrupted trailing key should be dropped, got err=%v", err)
	}
	val, err := reopened.Get("good")
	if err != nil || !bytes.Equal(val, []byte("keep")) {
		t.Fatalf("Get(good) = (%q, %v), want (\"keep\", nil)", val, err)
	}
}

func TestMidFileCorruptionReturnsError(t *testing.T) {
	db, path := openTestDB(t, nil)
	if err := db.Set("first", []byte("value-one")); err != nil {
		t.Fatal(err)
	}
	firstEnd := fileSize(t, path)
	if err := db.Set("second", []byte("value-two")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Flip a byte inside the first record's value.
	data[firstEnd-1] ^= 0xFF
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}

	_, err = Open(path, nil)
	if !errors.Is(err, ErrCorruptData) {
		t.Fatalf("Open with mid-file corruption err = %v, want ErrCorruptData", err)
	}
}

func TestVerifyOnReadDetectsCorruption(t *testing.T) {
	db, path := openTestDB(t, &Options{SyncOnWrite: true, VerifyOnRead: true})
	if err := db.Set("k", []byte("original")); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0x01
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := db.Get("k"); !errors.Is(err, ErrCorruptData) {
		t.Fatalf("Get with VerifyOnRead err = %v, want ErrCorruptData", err)
	}
}

func TestCompactionReclaimsSpaceAndCleansStaleTemp(t *testing.T) {
	db, path := openTestDB(t, &Options{SyncOnWrite: false})

	// Leave a stale compaction temp file to ensure Open removes it.
	if err := os.WriteFile(path+compactTempSuffix, []byte("stale"), 0o644); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 50; i++ {
		if err := db.Set("hot", []byte(fmt.Sprintf("version-%04d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Set("temp", []byte("remove-me")); err != nil {
		t.Fatal(err)
	}
	if err := db.Delete("temp"); err != nil {
		t.Fatal(err)
	}
	if err := db.Set("keep", []byte("forever")); err != nil {
		t.Fatal(err)
	}

	before, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if before.StaleRecords == 0 || before.ReclaimableBytes == 0 {
		t.Fatalf("expected stale records before compact, got %+v", before)
	}

	if err := db.Compact(); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}

	after, err := db.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if after.FileSize >= before.FileSize {
		t.Fatalf("expected smaller file after compact: before=%d after=%d", before.FileSize, after.FileSize)
	}
	if after.StaleRecords != 0 || after.ReclaimableBytes != 0 {
		t.Fatalf("expected zero stale/reclaimable after compact, got %+v", after)
	}

	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	if _, err := os.Stat(path + compactTempSuffix); !os.IsNotExist(err) {
		t.Fatalf("expected stale temp file to be removed, stat err=%v", err)
	}

	got, err := reopened.Get("hot")
	if err != nil || string(got) != "version-0049" {
		t.Fatalf("Get(hot) = (%q, %v), want (\"version-0049\", nil)", got, err)
	}
	got, err = reopened.Get("keep")
	if err != nil || string(got) != "forever" {
		t.Fatalf("Get(keep) = (%q, %v), want (\"forever\", nil)", got, err)
	}
	if _, err := reopened.Get("temp"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("Get(temp) err = %v, want ErrKeyNotFound", err)
	}
}

func TestConcurrentAccess(t *testing.T) {
	db, _ := openTestDB(t, &Options{SyncOnWrite: false})

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				key := fmt.Sprintf("key-%d-%d", id, i%20)
				val := []byte(fmt.Sprintf("val-%d", i))
				if err := db.Set(key, val); err != nil {
					t.Errorf("Set failed: %v", err)
					return
				}
				if _, err := db.Get(key); err != nil && !errors.Is(err, ErrKeyNotFound) {
					t.Errorf("Get failed: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestMemFSRecoveryAndCompaction(t *testing.T) {
	mem := NewMemFS()
	db, err := OpenWithMemFS(mem, "demo.kv", &Options{SyncOnWrite: true, VerifyOnRead: true})
	if err != nil {
		t.Fatalf("OpenWithMemFS failed: %v", err)
	}
	if err := db.Set("a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := db.Set("a", []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := db.Set("b", []byte("3")); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	raw, err := mem.ReadFile("demo.kv")
	if err != nil {
		t.Fatal(err)
	}
	// Simulate torn trailing write in memory.
	if err := mem.WriteFile("demo.kv", raw[:len(raw)-5]); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenWithMemFS(mem, "demo.kv", &Options{SyncOnWrite: true, VerifyOnRead: true})
	if err != nil {
		t.Fatalf("reopen MemFS failed: %v", err)
	}
	defer reopened.Close()

	st, err := reopened.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.TruncatedBytes == 0 {
		t.Fatalf("expected truncated bytes on reopen, got 0")
	}
	got, err := reopened.Get("a")
	if err != nil || string(got) != "2" {
		t.Fatalf("Get(a) = (%q, %v), want (\"2\", nil)", got, err)
	}
	if _, err := reopened.Get("b"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("Get(b) err = %v, want ErrKeyNotFound", err)
	}
	if err := reopened.Compact(); err != nil {
		t.Fatalf("Compact on MemFS failed: %v", err)
	}
}

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat(%q) failed: %v", path, err)
	}
	return info.Size()
}
