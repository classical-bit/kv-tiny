# kv-tiny

A single-file, append-only log-structured key-value store written in Go (Bitcask-inspired). Built as a clean, readable portfolio project exploring write-ahead logging (WAL), CRC32 checksums, tombstone deletes, crash recovery from torn writes, and atomic log compaction.

## On-Disk Binary Record Format

Every `Set` and `Delete` appends a self-contained, little-endian record to the data file:

```text
 0       4              12      13        17        21               21+K            21+K+V
 +-------+---------------+-------+---------+---------+----------------+---------------+
 | CRC32 |   Timestamp   | Flags | KeySize | ValSize |      Key       |     Value     |
 |  4 B  |      8 B      |  1 B  |   4 B   |   4 B   |   KeySize B    |   ValSize B   |
 +-------+---------------+-------+---------+---------+----------------+---------------+
 |<--- checksummed range starts at byte 4 ------------------------------------------>|
```

| Field | Size | Type | Description |
| :--- | :---: | :--- | :--- |
| `CRC32` | 4 B | `uint32` | IEEE CRC-32 computed over bytes `4..21+K+V` |
| `Timestamp` | 8 B | `uint64` | Unix nanoseconds |
| `Flags` | 1 B | `uint8` | `0x00` = live record (`Set`), `0x01` = tombstone (`Delete`) |
| `KeySize` | 4 B | `uint32` | Byte length of `Key` (must be > 0) |
| `ValSize` | 4 B | `uint32` | Byte length of `Value` (`0` for tombstones) |
| `Key` | `K` B | bytes | UTF-8/binary key bytes |
| `Value` | `V` B | bytes | Value bytes (empty live values are allowed) |

## How It Works

- **Write (`Set`):** Appends a checksummed record at the current end of the file, optionally calls `fsync` (`SyncOnWrite`, enabled by default), and updates the in-memory `keydir` map.
- **Delete (`Delete`):** Appends a tombstone record (`Flags = 0x01`, `ValSize = 0`) and removes the key from `keydir`. Deleting a missing key is a no-op.
- **Read (`Get`):** Looks up the key's value offset and length in `keydir` and performs a single `ReadAt` directly to the value bytes (`O(1)` lookup). Set `Options{VerifyOnRead: true}` to read the full record and verify its CRC32 on every `Get`.
- **Crash Recovery (`Open`):** Replays records sequentially from offset `0` to rebuild `keydir`. If the **tail** of the file ends with an incomplete header, a truncated payload, or a CRC mismatch at EOF, `Open` truncates back to the last valid record offset and syncs. Corruption in the middle of the file returns `ErrCorruptData` instead of silently discarding later records.
- **Compaction (`Compact`):** Writes only live records (in sorted key order) to `<db>.compact.tmp`, `fsync`s and closes it, atomically replaces the main file via `os.Rename`, reopens it, swaps `keydir`, and syncs the parent directory. Any leftover `.compact.tmp` from an interrupted run is removed on `Open`.

## Go Library Usage

```go
package main

import (
	"fmt"
	"log"

	kvtiny "github.com/classical-bit/kv-tiny"
)

func main() {
	db, err := kvtiny.Open("example.kv", nil) // nil uses DefaultOptions (SyncOnWrite: true)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	if err := db.Set("greeting", []byte("hello, world")); err != nil {
		log.Fatal(err)
	}

	val, err := db.Get("greeting")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(val))

	if err := db.Delete("greeting"); err != nil {
		log.Fatal(err)
	}

	if err := db.Compact(); err != nil {
		log.Fatal(err)
	}
}
```

## CLI Usage

Build the CLI:

```sh
go build -o kv-tiny ./cmd/kv-tiny
```

Commands (default DB path is `data.kv`, override with `-db` or `KV_TINY_DB`):

```sh
./kv-tiny -db my.kv set user:1 alice
./kv-tiny -db my.kv get user:1
./kv-tiny -db my.kv del user:1
./kv-tiny -db my.kv compact
./kv-tiny -db my.kv stats
```

Flags:
- `-db string`: path to database file (default `data.kv`, env `KV_TINY_DB`)
- `-sync`: fsync after each write (default `true`)
- `-verify`: verify CRC32 checksum on every `get` (default `false`)

## Interactive WebAssembly Demo

The `docs/` directory contains an interactive WAL visualizer powered by the **real `kv-tiny` Go engine** compiled to WebAssembly over `MemFS` (`cmd/wasm`). You can run `SET`, `GET`, `DEL`, `COMPACT`, simulate torn/corrupted trailing writes, and click **RECOVER** to watch `Open()` truncate back to the last valid record offset.

Rebuild the WASM bundle and preview locally:

```sh
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" docs/
GOOS=js GOARCH=wasm go build -o docs/kv-tiny.wasm ./cmd/wasm
python3 -m http.server -d docs 8080
```

Then open `http://localhost:8080`. To publish on GitHub Pages, set **Settings → Pages → Source** to `main` branch, `/docs` folder.

## Development

```sh
go vet ./...
go test -race -v ./...
go test -bench=. -benchmem ./...
```

## License

MIT
