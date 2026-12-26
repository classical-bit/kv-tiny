// Package kvtiny implements a single-file, append-only log-structured
// key-value store (Bitcask-inspired) with CRC32 checksums, crash recovery
// from torn trailing writes, and atomic compaction.
package kvtiny

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

const compactTempSuffix = ".compact.tmp"

// Options configures a DB instance.
type Options struct {
	// SyncOnWrite calls fsync after every Set and Delete when true.
	SyncOnWrite bool

	// VerifyOnRead reads the full record and verifies its CRC32 checksum on
	// every Get when true. When false, Get reads only the value bytes via ReadAt.
	VerifyOnRead bool
}

// DefaultOptions returns durable default options.
func DefaultOptions() Options {
	return Options{
		SyncOnWrite:  true,
		VerifyOnRead: false,
	}
}

// Stats reports storage and index metrics for the database.
type Stats struct {
	Path             string
	Keys             int
	TotalRecords     int64
	StaleRecords     int64
	FileSize         int64
	LiveBytes        int64
	ReclaimableBytes int64
	TruncatedBytes   int64
}

type entry struct {
	offset    int64
	valOffset int64
	valSize   uint32
	keySize   uint32
	timestamp uint64
}

func (e entry) recordSize() int64 {
	return headerSize + int64(e.keySize) + int64(e.valSize)
}

// DB is a single-file log-structured key-value store.
// All exported methods are safe for concurrent use.
type DB struct {
	mu             sync.RWMutex
	path           string
	opts           Options
	fs             fileSystem
	file           file
	keydir         map[string]entry
	writeOffset    int64
	totalRecords   int64
	liveBytes      int64
	truncatedBytes int64
	closed         bool
}

// Open opens or creates a kv-tiny database at path, replays the log to rebuild
// the in-memory keydir index, and truncates any incomplete or corrupted trailing
// record left by a crash.
//
// If opts is nil, DefaultOptions() is used.
func Open(path string, opts *Options) (*DB, error) {
	return openWithFS(path, opts, osFS{})
}

func openWithFS(path string, opts *Options, fs fileSystem) (*DB, error) {
	if path == "" {
		return nil, fmt.Errorf("kv-tiny: path must not be empty")
	}

	absPath, err := fs.Abs(path)
	if err != nil {
		return nil, err
	}

	if err := fs.MkdirAll(filepath.Dir(absPath), 0o755); err != nil {
		return nil, err
	}

	// Best-effort cleanup of any leftover temporary file from an interrupted compaction.
	_ = fs.Remove(absPath + compactTempSuffix)

	cfg := DefaultOptions()
	if opts != nil {
		cfg = *opts
	}

	f, err := fs.Open(absPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}

	db := &DB{
		path:   absPath,
		opts:   cfg,
		fs:     fs,
		file:   f,
		keydir: make(map[string]entry),
	}

	if err := db.recover(); err != nil {
		_ = f.Close()
		return nil, err
	}

	return db, nil
}

// recover replays all valid records from the beginning of the file into keydir.
// Torn trailing writes (truncated header, truncated payload, or CRC mismatch at
// EOF) are truncated back to the last valid record offset.
func (db *DB) recover() error {
	fileSize, err := db.file.Size()
	if err != nil {
		return err
	}

	var (
		offset       int64
		totalRecords int64
		liveBytes    int64
		hdrBuf       [headerSize]byte
	)

	keydir := make(map[string]entry)

	truncateTail := func() error {
		truncated := fileSize - offset
		if truncated <= 0 {
			return nil
		}
		if err := db.file.Truncate(offset); err != nil {
			return err
		}
		if err := db.file.Sync(); err != nil {
			return err
		}
		db.truncatedBytes = truncated
		return nil
	}

	for offset < fileSize {
		n, err := db.file.ReadAt(hdrBuf[:], offset)
		if err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				if n < headerSize {
					if err := truncateTail(); err != nil {
						return err
					}
					break
				}
			} else {
				return err
			}
		}

		hdr := decodeHeader(hdrBuf)
		if !isValidFlag(hdr.flags) || hdr.keySize == 0 || (hdr.flags == flagDelete && hdr.valSize != 0) {
			return fmt.Errorf("%w at offset %d: invalid header", ErrCorruptData, offset)
		}

		payloadSize := int64(hdr.keySize) + int64(hdr.valSize)
		recordEnd := offset + headerSize + payloadSize
		if payloadSize < 0 || recordEnd < offset || recordEnd > fileSize {
			// Record declares more bytes than exist in the file: torn trailing write.
			if err := truncateTail(); err != nil {
				return err
			}
			break
		}

		payload := make([]byte, payloadSize)
		if _, err := db.file.ReadAt(payload, offset+headerSize); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				if err := truncateTail(); err != nil {
					return err
				}
				break
			}
			return err
		}

		if got := recordCRC(hdrBuf, payload); got != hdr.crc {
			if recordEnd == fileSize {
				// Corrupted final record: treat as torn trailing write and truncate.
				if err := truncateTail(); err != nil {
					return err
				}
				break
			}
			return fmt.Errorf("%w at offset %d: crc mismatch (got 0x%08x, want 0x%08x)", ErrCorruptData, offset, got, hdr.crc)
		}

		key := string(payload[:hdr.keySize])
		totalRecords++

		if prev, exists := keydir[key]; exists {
			liveBytes -= prev.recordSize()
		}

		if hdr.flags == flagPut {
			e := entry{
				offset:    offset,
				valOffset: offset + headerSize + int64(hdr.keySize),
				valSize:   hdr.valSize,
				keySize:   hdr.keySize,
				timestamp: hdr.timestamp,
			}
			keydir[key] = e
			liveBytes += e.recordSize()
		} else {
			delete(keydir, key)
		}

		offset = recordEnd
	}

	db.keydir = keydir
	db.writeOffset = offset
	db.totalRecords = totalRecords
	db.liveBytes = liveBytes
	return nil
}

// Get retrieves the value associated with key.
// It returns ErrEmptyKey for empty keys, ErrClosed if the DB is closed, and
// ErrKeyNotFound if the key does not exist.
func (db *DB) Get(key string) ([]byte, error) {
	if key == "" {
		return nil, ErrEmptyKey
	}

	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.closed {
		return nil, ErrClosed
	}

	e, ok := db.keydir[key]
	if !ok {
		return nil, ErrKeyNotFound
	}

	if db.opts.VerifyOnRead {
		recLen := e.recordSize()
		buf := make([]byte, recLen)
		if _, err := db.file.ReadAt(buf, e.offset); err != nil {
			return nil, err
		}
		var hdrBuf [headerSize]byte
		copy(hdrBuf[:], buf[:headerSize])
		hdr := decodeHeader(hdrBuf)
		payload := buf[headerSize:]
		if got := recordCRC(hdrBuf, payload); got != hdr.crc {
			return nil, fmt.Errorf("%w at offset %d: crc mismatch (got 0x%08x, want 0x%08x)", ErrCorruptData, e.offset, got, hdr.crc)
		}
		val := make([]byte, hdr.valSize)
		copy(val, payload[hdr.keySize:])
		return val, nil
	}

	val := make([]byte, e.valSize)
	if e.valSize == 0 {
		return val, nil
	}
	if _, err := db.file.ReadAt(val, e.valOffset); err != nil {
		return nil, err
	}
	return val, nil
}

// Set appends a key-value record to the log and updates the in-memory index.
func (db *DB) Set(key string, value []byte) error {
	if key == "" {
		return ErrEmptyKey
	}

	db.mu.Lock()
	defer db.mu.Unlock()

	if db.closed {
		return ErrClosed
	}

	ts := uint64(time.Now().UnixNano())
	rec := encodeRecord(ts, flagPut, []byte(key), value)

	offset, err := db.appendRecord(rec)
	if err != nil {
		return err
	}

	if prev, exists := db.keydir[key]; exists {
		db.liveBytes -= prev.recordSize()
	}

	e := entry{
		offset:    offset,
		valOffset: offset + headerSize + int64(len(key)),
		valSize:   uint32(len(value)),
		keySize:   uint32(len(key)),
		timestamp: ts,
	}
	db.keydir[key] = e
	db.totalRecords++
	db.liveBytes += e.recordSize()
	return nil
}

// Delete appends a tombstone record for key and removes it from the index.
// Deleting a missing key is a no-op and returns nil.
func (db *DB) Delete(key string) error {
	if key == "" {
		return ErrEmptyKey
	}

	db.mu.Lock()
	defer db.mu.Unlock()

	if db.closed {
		return ErrClosed
	}

	prev, exists := db.keydir[key]
	if !exists {
		return nil
	}

	ts := uint64(time.Now().UnixNano())
	rec := encodeRecord(ts, flagDelete, []byte(key), nil)

	if _, err := db.appendRecord(rec); err != nil {
		return err
	}

	delete(db.keydir, key)
	db.totalRecords++
	db.liveBytes -= prev.recordSize()
	return nil
}

func (db *DB) appendRecord(rec []byte) (int64, error) {
	offset := db.writeOffset
	n, err := db.file.WriteAt(rec, offset)
	if err != nil {
		return 0, err
	}
	if n != len(rec) {
		return 0, io.ErrShortWrite
	}

	if db.opts.SyncOnWrite {
		if err := db.file.Sync(); err != nil {
			return 0, err
		}
	}

	db.writeOffset = offset + int64(n)
	return offset, nil
}

// Compact rewrites only live key-value records into a fresh temporary file,
// fsyncs it, and atomically swaps it in via os.Rename.
func (db *DB) Compact() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.closed {
		return ErrClosed
	}

	tmpPath := db.path + compactTempSuffix
	tmpFile, err := db.fs.Open(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}

	cleanup := true
	defer func() {
		if cleanup {
			_ = tmpFile.Close()
			_ = db.fs.Remove(tmpPath)
		}
	}()

	keys := make([]string, 0, len(db.keydir))
	for k := range db.keydir {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	newKeydir := make(map[string]entry, len(keys))
	var (
		newOffset    int64
		newLiveBytes int64
	)

	for _, k := range keys {
		oldEntry := db.keydir[k]
		val := make([]byte, oldEntry.valSize)
		if oldEntry.valSize > 0 {
			if _, err := db.file.ReadAt(val, oldEntry.valOffset); err != nil {
				return err
			}
		}

		rec := encodeRecord(oldEntry.timestamp, flagPut, []byte(k), val)
		n, err := tmpFile.WriteAt(rec, newOffset)
		if err != nil {
			return err
		}
		if n != len(rec) {
			return io.ErrShortWrite
		}

		ne := entry{
			offset:    newOffset,
			valOffset: newOffset + headerSize + int64(len(k)),
			valSize:   oldEntry.valSize,
			keySize:   uint32(len(k)),
			timestamp: oldEntry.timestamp,
		}
		newKeydir[k] = ne
		newOffset += int64(n)
		newLiveBytes += int64(n)
	}

	if err := tmpFile.Sync(); err != nil {
		return err
	}
	if err := tmpFile.Close(); err != nil {
		return err
	}
	cleanup = false

	if err := db.fs.Rename(tmpPath, db.path); err != nil {
		_ = db.fs.Remove(tmpPath)
		return err
	}

	newFile, err := db.fs.Open(db.path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}

	_ = db.file.Close()
	db.file = newFile
	db.keydir = newKeydir
	db.writeOffset = newOffset
	db.totalRecords = int64(len(newKeydir))
	db.liveBytes = newLiveBytes
	db.truncatedBytes = 0

	if err := db.fs.SyncDir(filepath.Dir(db.path)); err != nil {
		return err
	}
	return nil
}

// Stats returns current database statistics.
func (db *DB) Stats() (Stats, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.closed {
		return Stats{}, ErrClosed
	}

	liveCount := int64(len(db.keydir))
	stale := db.totalRecords - liveCount
	if stale < 0 {
		stale = 0
	}

	reclaimable := db.writeOffset - db.liveBytes
	if reclaimable < 0 {
		reclaimable = 0
	}

	return Stats{
		Path:             db.path,
		Keys:             len(db.keydir),
		TotalRecords:     db.totalRecords,
		StaleRecords:     stale,
		FileSize:         db.writeOffset,
		LiveBytes:        db.liveBytes,
		ReclaimableBytes: reclaimable,
		TruncatedBytes:   db.truncatedBytes,
	}, nil
}

// Close syncs (when SyncOnWrite is enabled) and closes the underlying file.
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if db.closed {
		return ErrClosed
	}
	db.closed = true

	if db.opts.SyncOnWrite {
		_ = db.file.Sync()
	}
	return db.file.Close()
}
