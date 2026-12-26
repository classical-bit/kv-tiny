//go:build js && wasm

package main

import (
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"sort"
	"syscall/js"

	kvtiny "github.com/classical-bit/kv-tiny"
)

const (
	demoDBPath = "demo.kv"
	headerSize = 21
	flagPut    = uint8(0x00)
	flagDelete = uint8(0x01)
)

var (
	mem    *kvtiny.MemFS
	db     *kvtiny.DB
	opts   = kvtiny.Options{SyncOnWrite: true, VerifyOnRead: true}
	seeded = false
)

type recordView struct {
	Index       int    `json:"index"`
	Offset      int    `json:"offset"`
	End         int    `json:"end"`
	Size        int    `json:"size"`
	CRC         string `json:"crc"`
	ExpectedCRC string `json:"expectedCrc,omitempty"`
	CRCOk       bool   `json:"crcOk"`
	Truncated   bool   `json:"truncated"`
	Timestamp   uint64 `json:"timestamp"`
	Flag        string `json:"flag"`
	Key         string `json:"key"`
	Value       string `json:"value"`
	KeySize     uint32 `json:"keySize"`
	ValSize     uint32 `json:"valSize"`
	Stale       bool   `json:"stale"`
	Note        string `json:"note,omitempty"`
}

type keydirView struct {
	Key       string `json:"key"`
	Offset    int    `json:"offset"`
	ValOffset int    `json:"valOffset"`
	ValSize   uint32 `json:"valSize"`
	Timestamp uint64 `json:"timestamp"`
}

type statsView struct {
	Keys             int   `json:"keys"`
	TotalRecords     int64 `json:"totalRecords"`
	StaleRecords     int64 `json:"staleRecords"`
	FileSize         int64 `json:"fileSize"`
	LiveBytes        int64 `json:"liveBytes"`
	ReclaimableBytes int64 `json:"reclaimableBytes"`
	TruncatedBytes   int64 `json:"truncatedBytes"`
}

type snapshotResponse struct {
	OK          bool         `json:"ok"`
	Error       string       `json:"error,omitempty"`
	Message     string       `json:"message,omitempty"`
	Dirty       bool         `json:"dirty"`
	Value       string       `json:"value,omitempty"`
	HasValue    bool         `json:"hasValue,omitempty"`
	Stats       statsView    `json:"stats"`
	Records     []recordView `json:"records"`
	Keydir      []keydirView `json:"keydir"`
	RawHexBytes int          `json:"rawHexBytes"`
	RawHex      string       `json:"rawHex"`
}

var dirtyState bool

func initDB(seed bool) error {
	mem = kvtiny.NewMemFS()
	dirtyState = false
	var err error
	db, err = kvtiny.OpenWithMemFS(mem, demoDBPath, &opts)
	if err != nil {
		return err
	}
	if seed {
		samples := [][2]string{
			{"user:1", "alice"},
			{"theme", "dark"},
			{"user:1", "alice-v2"},
			{"temp", "scratch"},
		}
		for _, kv := range samples {
			if err := db.Set(kv[0], []byte(kv[1])); err != nil {
				return err
			}
		}
		if err := db.Delete("temp"); err != nil {
			return err
		}
		seeded = true
	}
	return nil
}

func jsonOut(resp snapshotResponse) string {
	b, err := json.Marshal(resp)
	if err != nil {
		return `{"ok":false,"error":"marshal failed"}`
	}
	return string(b)
}

func buildSnapshot(message string) snapshotResponse {
	resp := snapshotResponse{
		OK:      true,
		Message: message,
		Dirty:   dirtyState,
		Records: []recordView{},
		Keydir:  []keydirView{},
	}

	raw, err := mem.ReadFile(demoDBPath)
	if err == nil {
		resp.RawHexBytes = len(raw)
		if len(raw) > 512 {
			resp.RawHex = hex.EncodeToString(raw[:512])
		} else {
			resp.RawHex = hex.EncodeToString(raw)
		}
		records, kd := decodeLog(raw)
		resp.Records = records
		resp.Keydir = kd
	}

	if db != nil {
		st, err := db.Stats()
		if err == nil {
			resp.Stats = statsView{
				Keys:             st.Keys,
				TotalRecords:     st.TotalRecords,
				StaleRecords:     st.StaleRecords,
				FileSize:         int64(len(raw)),
				LiveBytes:        st.LiveBytes,
				ReclaimableBytes: st.ReclaimableBytes,
				TruncatedBytes:   st.TruncatedBytes,
			}
		}
	}
	return resp
}

func decodeLog(raw []byte) ([]recordView, []keydirView) {
	records := []recordView{}
	latest := make(map[string]int)
	keydirMap := make(map[string]keydirView)

	offset := 0
	idx := 0
	total := len(raw)

	for offset < total {
		remaining := total - offset
		if remaining < headerSize {
			records = append(records, recordView{
				Index:     idx,
				Offset:    offset,
				End:       total,
				Size:      remaining,
				CRC:       "--------",
				CRCOk:     false,
				Truncated: true,
				Flag:      "TORN",
				Note:      fmt.Sprintf("Incomplete header (%d/%d bytes)", remaining, headerSize),
			})
			break
		}

		hdr := raw[offset : offset+headerSize]
		gotCRC := binary.LittleEndian.Uint32(hdr[0:4])
		ts := binary.LittleEndian.Uint64(hdr[4:12])
		flag := hdr[12]
		keySize := binary.LittleEndian.Uint32(hdr[13:17])
		valSize := binary.LittleEndian.Uint32(hdr[17:21])

		flagName := "UNKNOWN"
		if flag == flagPut {
			flagName = "PUT"
		} else if flag == flagDelete {
			flagName = "DEL"
		}

		payloadSize := int64(keySize) + int64(valSize)
		recEnd64 := int64(offset) + headerSize + payloadSize
		if flagName == "UNKNOWN" || keySize == 0 || (flag == flagDelete && valSize != 0) || recEnd64 > int64(total) {
			recEnd := total
			note := fmt.Sprintf("Truncated payload (declared %d bytes, found %d)", headerSize+payloadSize, total-offset)
			if flagName == "UNKNOWN" || keySize == 0 {
				note = "Invalid record header"
			}
			records = append(records, recordView{
				Index:     idx,
				Offset:    offset,
				End:       recEnd,
				Size:      recEnd - offset,
				CRC:       fmt.Sprintf("0x%08x", gotCRC),
				CRCOk:     false,
				Truncated: true,
				Timestamp: ts,
				Flag:      "TORN",
				KeySize:   keySize,
				ValSize:   valSize,
				Note:      note,
			})
			break
		}

		recEnd := int(recEnd64)
		payload := raw[offset+headerSize : recEnd]
		expectedCRC := crc32.Update(crc32.Update(0, crc32.IEEETable, hdr[4:]), crc32.IEEETable, payload)
		crcOk := gotCRC == expectedCRC

		key := string(payload[:keySize])
		val := string(payload[keySize:])

		rv := recordView{
			Index:       idx,
			Offset:      offset,
			End:         recEnd,
			Size:        recEnd - offset,
			CRC:         fmt.Sprintf("0x%08x", gotCRC),
			ExpectedCRC: fmt.Sprintf("0x%08x", expectedCRC),
			CRCOk:       crcOk,
			Truncated:   false,
			Timestamp:   ts,
			Flag:        flagName,
			Key:         key,
			Value:       val,
			KeySize:     keySize,
			ValSize:     valSize,
		}
		if !crcOk {
			rv.Flag = "CORRUPT"
			rv.Note = fmt.Sprintf("CRC32 mismatch (expected 0x%08x)", expectedCRC)
			records = append(records, rv)
			break
		}

		if prevIdx, exists := latest[key]; exists {
			records[prevIdx].Stale = true
		}
		latest[key] = len(records)
		records = append(records, rv)

		if flag == flagPut {
			keydirMap[key] = keydirView{
				Key:       key,
				Offset:    offset,
				ValOffset: offset + headerSize + int(keySize),
				ValSize:   valSize,
				Timestamp: ts,
			}
		} else {
			delete(keydirMap, key)
		}

		offset = recEnd
		idx++
	}

	keys := make([]string, 0, len(keydirMap))
	for k := range keydirMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	kd := make([]keydirView, 0, len(keys))
	for _, k := range keys {
		kd = append(kd, keydirMap[k])
	}
	return records, kd
}

func errResp(msg string) string {
	resp := buildSnapshot("")
	resp.OK = false
	resp.Error = msg
	return jsonOut(resp)
}

func main() {
	if err := initDB(true); err != nil {
		panic(err)
	}

	api := js.Global().Get("Object").New()

	api.Set("snapshot", js.FuncOf(func(_ js.Value, _ []js.Value) any {
		return jsonOut(buildSnapshot("Loaded kv-tiny WebAssembly engine"))
	}))

	api.Set("set", js.FuncOf(func(_ js.Value, args []js.Value) any {
		if dirtyState {
			return errResp("Log has a damaged tail. Click Recover first to simulate restart.")
		}
		if len(args) < 2 {
			return errResp("set requires key and value")
		}
		k := args[0].String()
		v := args[1].String()
		if err := db.Set(k, []byte(v)); err != nil {
			return errResp(err.Error())
		}
		return jsonOut(buildSnapshot(fmt.Sprintf("SET %q = %q (appended %d bytes)", k, v, headerSize+len(k)+len(v))))
	}))

	api.Set("get", js.FuncOf(func(_ js.Value, args []js.Value) any {
		if len(args) < 1 {
			return errResp("get requires key")
		}
		k := args[0].String()
		val, err := db.Get(k)
		if err != nil {
			return errResp(err.Error())
		}
		resp := buildSnapshot(fmt.Sprintf("GET %q → %q", k, string(val)))
		resp.Value = string(val)
		resp.HasValue = true
		return jsonOut(resp)
	}))

	api.Set("del", js.FuncOf(func(_ js.Value, args []js.Value) any {
		if dirtyState {
			return errResp("Log has a damaged tail. Click Recover first to simulate restart.")
		}
		if len(args) < 1 {
			return errResp("del requires key")
		}
		k := args[0].String()
		if err := db.Delete(k); err != nil {
			return errResp(err.Error())
		}
		return jsonOut(buildSnapshot(fmt.Sprintf("DEL %q (tombstone appended if key existed)", k)))
	}))

	api.Set("compact", js.FuncOf(func(_ js.Value, _ []js.Value) any {
		if dirtyState {
			return errResp("Log has a damaged tail. Click Recover first before compacting.")
		}
		before, _ := db.Stats()
		if err := db.Compact(); err != nil {
			return errResp(err.Error())
		}
		after, _ := db.Stats()
		saved := before.FileSize - after.FileSize
		return jsonOut(buildSnapshot(fmt.Sprintf("COMPACT complete: reclaimed %d bytes (%d → %d bytes)", saved, before.FileSize, after.FileSize)))
	}))

	api.Set("crashTruncate", js.FuncOf(func(_ js.Value, _ []js.Value) any {
		raw, err := mem.ReadFile(demoDBPath)
		if err != nil || len(raw) == 0 {
			return errResp("Write at least one record before simulating a torn write.")
		}
		cut := 6
		if len(raw) <= cut {
			cut = len(raw) / 2
		}
		if cut == 0 {
			cut = 1
		}
		if err := mem.WriteFile(demoDBPath, raw[:len(raw)-cut]); err != nil {
			return errResp(err.Error())
		}
		dirtyState = true
		return jsonOut(buildSnapshot(fmt.Sprintf("Simulated power loss: truncated trailing %d bytes mid-record. Click Recover to run Open().", cut)))
	}))

	api.Set("crashCorrupt", js.FuncOf(func(_ js.Value, _ []js.Value) any {
		raw, err := mem.ReadFile(demoDBPath)
		if err != nil || len(raw) == 0 {
			return errResp("Write at least one record before simulating corruption.")
		}
		raw[len(raw)-1] ^= 0xFF
		if err := mem.WriteFile(demoDBPath, raw); err != nil {
			return errResp(err.Error())
		}
		dirtyState = true
		return jsonOut(buildSnapshot("Simulated bit-flip in the trailing record's last byte. Click Recover to run Open()."))
	}))

	api.Set("recover", js.FuncOf(func(_ js.Value, _ []js.Value) any {
		if db != nil {
			_ = db.Close()
		}
		reopened, err := kvtiny.OpenWithMemFS(mem, demoDBPath, &opts)
		if err != nil {
			return errResp(err.Error())
		}
		db = reopened
		dirtyState = false
		st, _ := db.Stats()
		msg := fmt.Sprintf("Recovered cleanly: %d live keys indexed.", st.Keys)
		if st.TruncatedBytes > 0 {
			msg = fmt.Sprintf("Recovered! Truncated %d damaged trailing bytes back to valid boundary.", st.TruncatedBytes)
		}
		return jsonOut(buildSnapshot(msg))
	}))

	api.Set("reset", js.FuncOf(func(_ js.Value, args []js.Value) any {
		seed := true
		if len(args) > 0 {
			seed = args[0].Bool()
		}
		if db != nil {
			_ = db.Close()
		}
		if err := initDB(seed); err != nil {
			return errResp(err.Error())
		}
		if seed {
			return jsonOut(buildSnapshot("Reset database with sample WAL records."))
		}
		return jsonOut(buildSnapshot("Cleared database."))
	}))

	js.Global().Set("kvTiny", api)
	select {}
}
