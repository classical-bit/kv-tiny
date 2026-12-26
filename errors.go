package kvtiny

import "errors"

var (
	// ErrKeyNotFound is returned when a key does not exist in the store.
	ErrKeyNotFound = errors.New("kv-tiny: key not found")

	// ErrEmptyKey is returned when an empty key is passed to Get, Set, or Delete.
	ErrEmptyKey = errors.New("kv-tiny: key must not be empty")

	// ErrCorruptData is returned when non-trailing corruption is detected in the log.
	ErrCorruptData = errors.New("kv-tiny: corrupt record data")

	// ErrClosed is returned when an operation is attempted on a closed DB.
	ErrClosed = errors.New("kv-tiny: database is closed")
)
