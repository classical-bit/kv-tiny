package kvtiny

import (
	"io"
	"os"
	"path/filepath"
	"sync"
)

// MemFS is an in-memory filesystem implementation for running kv-tiny without
// OS disk access (for example, in WebAssembly or isolated tests).
type MemFS struct {
	mu    sync.Mutex
	files map[string]*memInode
}

type memInode struct {
	mu   sync.RWMutex
	data []byte
}

// NewMemFS creates an empty in-memory filesystem.
func NewMemFS() *MemFS {
	return &MemFS{
		files: make(map[string]*memInode),
	}
}

func (m *MemFS) Abs(path string) (string, error) {
	return filepath.Clean(path), nil
}

func (m *MemFS) MkdirAll(string, os.FileMode) error {
	return nil
}

func (m *MemFS) Open(path string, flag int, _ os.FileMode) (file, error) {
	name := filepath.Clean(path)

	m.mu.Lock()
	defer m.mu.Unlock()

	inode, ok := m.files[name]
	if !ok {
		if flag&os.O_CREATE == 0 {
			return nil, os.ErrNotExist
		}
		inode = &memInode{}
		m.files[name] = inode
	} else if flag&os.O_TRUNC != 0 {
		inode.mu.Lock()
		inode.data = inode.data[:0]
		inode.mu.Unlock()
	}

	return &memFile{inode: inode}, nil
}

func (m *MemFS) Rename(oldpath, newpath string) error {
	oldName := filepath.Clean(oldpath)
	newName := filepath.Clean(newpath)

	m.mu.Lock()
	defer m.mu.Unlock()

	inode, ok := m.files[oldName]
	if !ok {
		return os.ErrNotExist
	}
	m.files[newName] = inode
	delete(m.files, oldName)
	return nil
}

func (m *MemFS) Remove(path string) error {
	name := filepath.Clean(path)

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.files[name]; !ok {
		return os.ErrNotExist
	}
	delete(m.files, name)
	return nil
}

func (m *MemFS) SyncDir(string) error {
	return nil
}

// ReadFile returns a copy of the bytes stored at path.
func (m *MemFS) ReadFile(path string) ([]byte, error) {
	name := filepath.Clean(path)

	m.mu.Lock()
	inode, ok := m.files[name]
	m.mu.Unlock()
	if !ok {
		return nil, os.ErrNotExist
	}

	inode.mu.RLock()
	defer inode.mu.RUnlock()
	out := make([]byte, len(inode.data))
	copy(out, inode.data)
	return out, nil
}

// WriteFile replaces the contents of path with a copy of data.
func (m *MemFS) WriteFile(path string, data []byte) error {
	name := filepath.Clean(path)

	m.mu.Lock()
	inode, ok := m.files[name]
	if !ok {
		inode = &memInode{}
		m.files[name] = inode
	}
	m.mu.Unlock()

	inode.mu.Lock()
	defer inode.mu.Unlock()
	inode.data = make([]byte, len(data))
	copy(inode.data, data)
	return nil
}

// OpenWithMemFS opens or creates a DB backed by the provided MemFS.
func OpenWithMemFS(mem *MemFS, path string, opts *Options) (*DB, error) {
	return openWithFS(path, opts, mem)
}

type memFile struct {
	inode *memInode
}

func (f *memFile) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, io.ErrUnexpectedEOF
	}
	f.inode.mu.RLock()
	defer f.inode.mu.RUnlock()

	if off >= int64(len(f.inode.data)) {
		return 0, io.EOF
	}
	n := copy(p, f.inode.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *memFile) WriteAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, io.ErrShortWrite
	}
	f.inode.mu.Lock()
	defer f.inode.mu.Unlock()

	end := int(off) + len(p)
	if end > len(f.inode.data) {
		grown := make([]byte, end)
		copy(grown, f.inode.data)
		f.inode.data = grown
	}
	copy(f.inode.data[off:], p)
	return len(p), nil
}

func (f *memFile) Truncate(size int64) error {
	if size < 0 {
		return os.ErrInvalid
	}
	f.inode.mu.Lock()
	defer f.inode.mu.Unlock()

	n := int(size)
	if n <= len(f.inode.data) {
		f.inode.data = f.inode.data[:n]
		return nil
	}
	grown := make([]byte, n)
	copy(grown, f.inode.data)
	f.inode.data = grown
	return nil
}

func (f *memFile) Sync() error {
	return nil
}

func (f *memFile) Size() (int64, error) {
	f.inode.mu.RLock()
	defer f.inode.mu.RUnlock()
	return int64(len(f.inode.data)), nil
}

func (f *memFile) Close() error {
	return nil
}
