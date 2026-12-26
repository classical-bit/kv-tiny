package main

import (
	"errors"
	"flag"
	"fmt"
	"os"

	kvtiny "github.com/classical-bit/kv-tiny"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	defaultPath := os.Getenv("KV_TINY_DB")
	if defaultPath == "" {
		defaultPath = "data.kv"
	}

	fs := flag.NewFlagSet("kv-tiny", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	dbPath := fs.String("db", defaultPath, "path to the database file (env: KV_TINY_DB)")
	syncOnWrite := fs.Bool("sync", true, "fsync after each write")
	verifyOnRead := fs.Bool("verify", false, "verify CRC32 checksum on every get")
	fs.Usage = func() {
		fmt.Fprintln(os.Stderr, "Usage: kv-tiny [flags] <command> [args]")
		fmt.Fprintln(os.Stderr, "")
		fmt.Fprintln(os.Stderr, "Commands:")
		fmt.Fprintln(os.Stderr, "  set <key> <value>   Set a key to a value")
		fmt.Fprintln(os.Stderr, "  get <key>           Print the value for a key")
		fmt.Fprintln(os.Stderr, "  del <key>           Delete a key (appends tombstone)")
		fmt.Fprintln(os.Stderr, "  compact             Compact the log and reclaim dead space")
		fmt.Fprintln(os.Stderr, "  stats               Print database statistics")
		fmt.Fprintln(os.Stderr, "")
		fmt.Fprintln(os.Stderr, "Flags:")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}

	cmdArgs := fs.Args()
	if len(cmdArgs) == 0 {
		fs.Usage()
		return errors.New("missing command")
	}

	cmd := cmdArgs[0]
	if cmd == "help" {
		fs.Usage()
		return nil
	}

	opts := kvtiny.Options{
		SyncOnWrite:  *syncOnWrite,
		VerifyOnRead: *verifyOnRead,
	}

	db, err := kvtiny.Open(*dbPath, &opts)
	if err != nil {
		return err
	}
	defer func() {
		_ = db.Close()
	}()

	switch cmd {
	case "set":
		if len(cmdArgs) != 3 {
			return errors.New("usage: kv-tiny set <key> <value>")
		}
		if err := db.Set(cmdArgs[1], []byte(cmdArgs[2])); err != nil {
			return err
		}
		return nil

	case "get":
		if len(cmdArgs) != 2 {
			return errors.New("usage: kv-tiny get <key>")
		}
		val, err := db.Get(cmdArgs[1])
		if err != nil {
			return err
		}
		fmt.Println(string(val))
		return nil

	case "del":
		if len(cmdArgs) != 2 {
			return errors.New("usage: kv-tiny del <key>")
		}
		return db.Delete(cmdArgs[1])

	case "compact":
		if len(cmdArgs) != 1 {
			return errors.New("usage: kv-tiny compact")
		}
		return db.Compact()

	case "stats":
		if len(cmdArgs) != 1 {
			return errors.New("usage: kv-tiny stats")
		}
		st, err := db.Stats()
		if err != nil {
			return err
		}
		fmt.Printf("path:              %s\n", st.Path)
		fmt.Printf("keys:              %d\n", st.Keys)
		fmt.Printf("total_records:     %d\n", st.TotalRecords)
		fmt.Printf("stale_records:     %d\n", st.StaleRecords)
		fmt.Printf("file_size:         %d bytes\n", st.FileSize)
		fmt.Printf("live_bytes:        %d bytes\n", st.LiveBytes)
		fmt.Printf("reclaimable_bytes: %d bytes\n", st.ReclaimableBytes)
		if st.TruncatedBytes > 0 {
			fmt.Printf("truncated_on_open: %d bytes\n", st.TruncatedBytes)
		}
		return nil

	default:
		fs.Usage()
		return fmt.Errorf("unknown command %q", cmd)
	}
}
