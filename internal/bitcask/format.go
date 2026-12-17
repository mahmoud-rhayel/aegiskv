package bitcask

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

// On-disk record types inside data files.
const (
	recPut    byte = 1
	recDelete byte = 2
	recMeta   byte = 3 // carries only a sequence number (applied index)
	recFooter byte = 4 // written when a file is sealed; marks it immutable
)

// Hint file record types.
const (
	hintEntry byte = 1
	hintEnd   byte = 2
)

const (
	fileHeaderSize = 16
	fileVersion    = 1
	flagEncrypted  = 1 << 0
)

var (
	dataMagic = [8]byte{'A', 'E', 'G', 'I', 'S', 'D', 'A', 'T'}
	hintMagic = [8]byte{'A', 'E', 'G', 'I', 'S', 'H', 'N', 'T'}
)

// ErrCorrupt reports damage to durable data.
var ErrCorrupt = errors.New("bitcask: corrupt data")

func encodeFileHeader(m [8]byte, flags byte) []byte {
	h := make([]byte, fileHeaderSize)
	copy(h[0:8], m[:])
	h[8] = fileVersion
	h[9] = flags
	binary.LittleEndian.PutUint32(h[12:16], crc32.ChecksumIEEE(h[0:12]))
	return h
}

func decodeFileHeader(m [8]byte, h []byte) (byte, error) {
	if len(h) != fileHeaderSize || string(h[0:8]) != string(m[:]) {
		return 0, fmt.Errorf("%w: bad file magic", ErrCorrupt)
	}
	if binary.LittleEndian.Uint32(h[12:16]) != crc32.ChecksumIEEE(h[0:12]) {
		return 0, fmt.Errorf("%w: file header checksum", ErrCorrupt)
	}
	if h[8] != fileVersion {
		return 0, fmt.Errorf("bitcask: unsupported file version %d", h[8])
	}
	return h[9], nil
}

// entry is the decoded logical content of a data record.
type entry struct {
	seq      uint64
	expireAt int64
	key      []byte
	value    []byte
}

// encodeEntry serialises an entry: seq | expireAt | keyLen | key | value.
func encodeEntry(dst []byte, e entry) []byte {
	dst = binary.LittleEndian.AppendUint64(dst, e.seq)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(e.expireAt)) // #nosec G115 -- round-trips through decodeEntry
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(e.key))) // #nosec G115 -- keys are bounded by MaxKeySize
	dst = append(dst, e.key...)
	return append(dst, e.value...)
}

func decodeEntry(b []byte) (entry, error) {
	if len(b) < 20 {
		return entry{}, fmt.Errorf("%w: short entry", ErrCorrupt)
	}
	e := entry{
		seq:      binary.LittleEndian.Uint64(b[0:8]),
		expireAt: int64(binary.LittleEndian.Uint64(b[8:16])), // #nosec G115 -- inverse of encodeEntry
	}
	kl := binary.LittleEndian.Uint32(b[16:20])
	if int(kl) > len(b)-20 {
		return entry{}, fmt.Errorf("%w: key length out of range", ErrCorrupt)
	}
	e.key = b[20 : 20+kl]
	e.value = b[20+kl:]
	return e, nil
}

// hint is a keydir entry persisted in a hint file.
type hint struct {
	seq      uint64
	expireAt int64
	offset   int64
	size     uint32
	tomb     bool
	key      []byte
}

func encodeHint(dst []byte, h hint) []byte {
	dst = binary.LittleEndian.AppendUint64(dst, h.seq)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(h.expireAt)) // #nosec G115 -- round-trips through decodeHint
	dst = binary.LittleEndian.AppendUint64(dst, uint64(h.offset))   // #nosec G115 -- offsets are non-negative
	dst = binary.LittleEndian.AppendUint32(dst, h.size)
	var t byte
	if h.tomb {
		t = 1
	}
	dst = append(dst, t)
	return append(dst, h.key...)
}

func decodeHint(b []byte) (hint, error) {
	if len(b) < 29 {
		return hint{}, fmt.Errorf("%w: short hint", ErrCorrupt)
	}
	return hint{
		seq:      binary.LittleEndian.Uint64(b[0:8]),
		expireAt: int64(binary.LittleEndian.Uint64(b[8:16])),  // #nosec G115 -- inverse of encodeHint
		offset:   int64(binary.LittleEndian.Uint64(b[16:24])), // #nosec G115 -- inverse of encodeHint
		size:     binary.LittleEndian.Uint32(b[24:28]),
		tomb:     b[28] == 1,
		key:      b[29:],
	}, nil
}

// recordAAD binds a sealed record to its file, offset and type.
func recordAAD(dst []byte, kind byte, fileID uint32, offset int64, typ byte) []byte {
	dst = append(dst[:0], kind)
	dst = binary.LittleEndian.AppendUint32(dst, fileID)
	dst = binary.LittleEndian.AppendUint64(dst, uint64(offset)) // #nosec G115 -- offsets are non-negative
	return append(dst, typ)
}
