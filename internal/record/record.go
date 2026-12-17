// Package record implements the checksummed framing shared by every AegisKV
// on-disk format (WAL segments, data files, hint files and snapshots).
//
// Frame layout (little endian):
//
//	+----------------+----------------+--------+-----------------+
//	| length (u32)   | crc32c (u32)   | type   | payload ...     |
//	+----------------+----------------+--------+-----------------+
//
// The CRC-32C (Castagnoli) checksum covers the type byte and the payload, so a
// torn or bit-rotted frame is detected before its contents are interpreted.
// Length is bounded by MaxPayload so that a corrupted length field can never
// trigger a huge allocation.
package record

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
)

// HeaderSize is the fixed size of a frame header.
const HeaderSize = 9

// MaxPayload bounds the payload of a single frame (64 MiB).
const MaxPayload = 64 << 20

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

var (
	// ErrTorn indicates the input ended in the middle of a frame.
	ErrTorn = errors.New("record: torn frame")
	// ErrChecksum indicates a frame whose checksum does not match its content.
	ErrChecksum = errors.New("record: checksum mismatch")
	// ErrTooLarge indicates a length field larger than MaxPayload.
	ErrTooLarge = errors.New("record: frame length exceeds limit")
)

// Checksum computes the frame checksum for a type and payload.
func Checksum(typ byte, payload []byte) uint32 {
	c := crc32.Update(0, castagnoli, []byte{typ})
	return crc32.Update(c, castagnoli, payload)
}

// AppendFrame appends a framed record to dst. It panics if payload exceeds
// MaxPayload, which callers prevent through input validation.
func AppendFrame(dst []byte, typ byte, payload []byte) []byte {
	if len(payload) > MaxPayload {
		panic(fmt.Sprintf("record: payload of %d bytes exceeds limit", len(payload)))
	}
	var hdr [HeaderSize]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(payload))) // #nosec G115 -- bounded by MaxPayload above
	binary.LittleEndian.PutUint32(hdr[4:8], Checksum(typ, payload))
	hdr[8] = typ
	dst = append(dst, hdr[:]...)
	return append(dst, payload...)
}

// FrameSize returns the encoded size of a frame with the given payload length.
func FrameSize(payloadLen int) int { return HeaderSize + payloadLen }

// Reader decodes frames sequentially and tracks the byte offset of each one.
type Reader struct {
	r      *bufio.Reader
	offset int64
	hdr    [HeaderSize]byte
}

// NewReader wraps r. base is the file offset at which r starts, so reported
// offsets are absolute file positions.
func NewReader(r io.Reader, base int64) *Reader {
	return &Reader{r: bufio.NewReaderSize(r, 256<<10), offset: base}
}

// Offset is the absolute offset of the next frame to be read.
func (r *Reader) Offset() int64 { return r.offset }

// Next reads one frame. It returns io.EOF at a clean end of input, ErrTorn
// when the input ends mid-frame, ErrChecksum on checksum mismatch and
// ErrTooLarge on an implausible length. On error the reader's offset still
// points at the start of the failing frame.
func (r *Reader) Next() (typ byte, payload []byte, err error) {
	n, err := io.ReadFull(r.r, r.hdr[:])
	if err != nil {
		if err == io.EOF && n == 0 {
			return 0, nil, io.EOF
		}
		return 0, nil, ErrTorn
	}
	length := binary.LittleEndian.Uint32(r.hdr[0:4])
	sum := binary.LittleEndian.Uint32(r.hdr[4:8])
	typ = r.hdr[8]
	if length > MaxPayload {
		return 0, nil, ErrTooLarge
	}
	payload = make([]byte, length)
	if _, err := io.ReadFull(r.r, payload); err != nil {
		return 0, nil, ErrTorn
	}
	if Checksum(typ, payload) != sum {
		return 0, nil, ErrChecksum
	}
	r.offset += int64(HeaderSize) + int64(length)
	return typ, payload, nil
}

// PeekLength reports the payload length encoded in a frame header without
// validating it. It is used by recovery to look past a damaged frame.
func PeekLength(hdr []byte) (uint32, bool) {
	if len(hdr) < HeaderSize {
		return 0, false
	}
	return binary.LittleEndian.Uint32(hdr[0:4]), true
}

// ValidFrameAt reports whether a complete, checksum-valid frame begins at
// buf[0]. Recovery uses this to distinguish a torn tail (garbage after the
// failure point) from mid-log corruption (valid frames after the failure).
func ValidFrameAt(buf []byte) bool {
	if len(buf) < HeaderSize {
		return false
	}
	length := binary.LittleEndian.Uint32(buf[0:4])
	if length > MaxPayload || int64(len(buf)) < int64(HeaderSize)+int64(length) {
		return false
	}
	sum := binary.LittleEndian.Uint32(buf[4:8])
	payload := buf[HeaderSize : HeaderSize+int(length)]
	return length > 0 && Checksum(buf[8], payload) == sum
}

// Parse decodes exactly one complete frame from buf (as read with ReadAt at a
// known offset and size). It validates length and checksum.
func Parse(buf []byte) (typ byte, payload []byte, err error) {
	if len(buf) < HeaderSize {
		return 0, nil, ErrTorn
	}
	length := binary.LittleEndian.Uint32(buf[0:4])
	if length > MaxPayload {
		return 0, nil, ErrTooLarge
	}
	if int64(len(buf)) != int64(HeaderSize)+int64(length) {
		return 0, nil, ErrTorn
	}
	typ = buf[8]
	payload = buf[HeaderSize:]
	if Checksum(typ, payload) != binary.LittleEndian.Uint32(buf[4:8]) {
		return 0, nil, ErrChecksum
	}
	return typ, payload, nil
}
