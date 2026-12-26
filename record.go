package kvtiny

import (
	"encoding/binary"
	"hash/crc32"
)

const (
	// headerSize is the fixed 21-byte binary header:
	//   [0:4]   CRC32     (uint32, IEEE over bytes 4..end)
	//   [4:12]  Timestamp (uint64, Unix nanoseconds)
	//   [12]    Flags     (uint8, 0x00 = Put, 0x01 = Delete tombstone)
	//   [13:17] KeySize   (uint32, byte length of key)
	//   [17:21] ValSize   (uint32, byte length of value)
	headerSize = 21

	flagPut    uint8 = 0x00
	flagDelete uint8 = 0x01
)

type recordHeader struct {
	crc       uint32
	timestamp uint64
	flags     uint8
	keySize   uint32
	valSize   uint32
}

// encodeRecord serializes a record into a single contiguous byte slice.
func encodeRecord(timestamp uint64, flags uint8, key, value []byte) []byte {
	keyLen := len(key)
	valLen := len(value)
	buf := make([]byte, headerSize+keyLen+valLen)

	binary.LittleEndian.PutUint64(buf[4:12], timestamp)
	buf[12] = flags
	binary.LittleEndian.PutUint32(buf[13:17], uint32(keyLen))
	binary.LittleEndian.PutUint32(buf[17:21], uint32(valLen))
	copy(buf[headerSize:headerSize+keyLen], key)
	copy(buf[headerSize+keyLen:], value)

	checksum := crc32.ChecksumIEEE(buf[4:])
	binary.LittleEndian.PutUint32(buf[0:4], checksum)
	return buf
}

func decodeHeader(buf [headerSize]byte) recordHeader {
	return recordHeader{
		crc:       binary.LittleEndian.Uint32(buf[0:4]),
		timestamp: binary.LittleEndian.Uint64(buf[4:12]),
		flags:     buf[12],
		keySize:   binary.LittleEndian.Uint32(buf[13:17]),
		valSize:   binary.LittleEndian.Uint32(buf[17:21]),
	}
}

// recordCRC computes the IEEE CRC32 over header bytes [4:21] plus key and value payloads.
func recordCRC(hdrBytes [headerSize]byte, payload []byte) uint32 {
	crc := crc32.Update(0, crc32.IEEETable, hdrBytes[4:])
	return crc32.Update(crc, crc32.IEEETable, payload)
}

func isValidFlag(flag uint8) bool {
	return flag == flagPut || flag == flagDelete
}
