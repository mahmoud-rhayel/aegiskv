package fsm

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mahmoud-rhayel/aegiskv/internal/fsutil"
	"github.com/mahmoud-rhayel/aegiskv/internal/record"
	"github.com/mahmoud-rhayel/aegiskv/internal/seal"
)

// Snapshot file layout:
//
//	header (40 bytes): "AEGISSNP" | version | flags | 2 reserved | index u64 |
//	                   term u64 | created unix ms i64 | crc32(header[0:36])
//	frames:            kv records (type 1), then one end record (type 2)
//	                   carrying the record count
//
// Record payloads are sealed with AES-256-GCM when encryption is enabled and
// bound to (index, term, record number) through the AAD, so records cannot be
// dropped, duplicated or reordered without detection. The end record defends
// against truncation. Snapshots are written to a temporary file, fsynced and
// atomically renamed.
const (
	snapHeaderSize = 40
	snapVersion    = 1
	snapEncrypted  = 1 << 0
	snapKV         = 1
	snapEnd        = 2
	snapSuffix     = ".snap"
)

var snapMagic = [8]byte{'A', 'E', 'G', 'I', 'S', 'S', 'N', 'P'}

// ErrBadSnapshot reports a snapshot file that failed validation.
var ErrBadSnapshot = errors.New("fsm: invalid snapshot")

// SnapshotName is the file name of the snapshot at (index, term).
func SnapshotName(index, term uint64) string {
	return fmt.Sprintf("%016x-%016x%s", index, term, snapSuffix)
}

// SnapshotRef identifies a snapshot file on disk.
type SnapshotRef struct {
	Index, Term uint64
	Path        string
}

// listSnapshots returns snapshots in dir ordered by index.
func listSnapshots(dir string) ([]SnapshotRef, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var out []SnapshotRef
	for _, e := range ents {
		n := e.Name()
		if e.IsDir() || !strings.HasSuffix(n, snapSuffix) {
			continue
		}
		parts := strings.SplitN(strings.TrimSuffix(n, snapSuffix), "-", 2)
		if len(parts) != 2 {
			continue
		}
		idx, err1 := strconv.ParseUint(parts[0], 16, 64)
		term, err2 := strconv.ParseUint(parts[1], 16, 64)
		if err1 != nil || err2 != nil {
			continue
		}
		out = append(out, SnapshotRef{Index: idx, Term: term, Path: filepath.Join(dir, n)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Index < out[j].Index })
	return out, nil
}

func snapAAD(index, term, n uint64, typ byte) []byte {
	b := make([]byte, 0, 25)
	b = binary.LittleEndian.AppendUint64(b, index)
	b = binary.LittleEndian.AppendUint64(b, term)
	b = binary.LittleEndian.AppendUint64(b, n)
	return append(b, typ)
}

// snapshotWriter streams records into a temporary snapshot file.
type snapshotWriter struct {
	f           *os.File
	bw          *bufio.Writer
	sealer      *seal.Sealer
	index, term uint64
	n           uint64
	final       string
}

func newSnapshotWriter(dir string, index, term uint64, sealer *seal.Sealer) (*snapshotWriter, error) {
	if err := fsutil.MkdirAll(dir); err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(dir, ".tmp-snap-*")
	if err != nil {
		return nil, err
	}
	w := &snapshotWriter{f: f, bw: bufio.NewWriterSize(f, 1<<20), sealer: sealer, index: index, term: term,
		final: filepath.Join(dir, SnapshotName(index, term))}
	var flags byte
	if sealer != nil {
		flags = snapEncrypted
	}
	h := make([]byte, snapHeaderSize)
	copy(h[0:8], snapMagic[:])
	h[8] = snapVersion
	h[9] = flags
	binary.LittleEndian.PutUint64(h[12:20], index)
	binary.LittleEndian.PutUint64(h[20:28], term)
	binary.LittleEndian.PutUint64(h[28:36], uint64(time.Now().UnixMilli())) // #nosec G115 -- current time is positive
	binary.LittleEndian.PutUint32(h[36:40], crc32.ChecksumIEEE(h[0:36]))
	if _, err := w.bw.Write(h); err != nil {
		w.abort()
		return nil, err
	}
	return w, nil
}

func (w *snapshotWriter) frame(typ byte, payload []byte) error {
	if w.sealer != nil {
		payload = w.sealer.Seal(nil, payload, snapAAD(w.index, w.term, w.n, typ))
	}
	w.n++
	_, err := w.bw.Write(record.AppendFrame(nil, typ, payload))
	return err
}

func (w *snapshotWriter) put(key, value []byte, expireAt int64) error {
	p := make([]byte, 0, 12+len(key)+len(value))
	p = binary.LittleEndian.AppendUint64(p, uint64(expireAt)) // #nosec G115 -- round-trips through readSnapshot
	p = binary.LittleEndian.AppendUint32(p, uint32(len(key))) // #nosec G115 -- keys are size bounded
	p = append(p, key...)
	p = append(p, value...)
	return w.frame(snapKV, p)
}

func (w *snapshotWriter) commit() (string, error) {
	count := w.n
	if err := w.frame(snapEnd, binary.LittleEndian.AppendUint64(nil, count)); err != nil {
		w.abort()
		return "", err
	}
	if err := w.bw.Flush(); err != nil {
		w.abort()
		return "", err
	}
	if err := w.f.Sync(); err != nil {
		w.abort()
		return "", err
	}
	if err := w.f.Close(); err != nil {
		_ = os.Remove(w.f.Name())
		return "", err
	}
	if err := os.Rename(w.f.Name(), w.final); err != nil {
		_ = os.Remove(w.f.Name())
		return "", err
	}
	return w.final, fsutil.SyncDir(filepath.Dir(w.final))
}

func (w *snapshotWriter) abort() {
	_ = w.f.Close()
	_ = os.Remove(w.f.Name())
}

// SnapshotInfo describes a validated snapshot file.
type SnapshotInfo struct {
	Index, Term uint64
	Records     uint64
	Encrypted   bool
	CreatedAt   time.Time
}

// readSnapshot validates a snapshot stream end to end and calls fn for every
// record (fn may be nil to only validate).
func readSnapshot(r io.Reader, sealer *seal.Sealer, fn func(key, value []byte, expireAt int64) error) (SnapshotInfo, error) {
	var info SnapshotInfo
	h := make([]byte, snapHeaderSize)
	if _, err := io.ReadFull(r, h); err != nil {
		return info, fmt.Errorf("%w: header: %v", ErrBadSnapshot, err)
	}
	if string(h[0:8]) != string(snapMagic[:]) || h[8] != snapVersion ||
		binary.LittleEndian.Uint32(h[36:40]) != crc32.ChecksumIEEE(h[0:36]) {
		return info, fmt.Errorf("%w: bad header", ErrBadSnapshot)
	}
	info.Encrypted = h[9]&snapEncrypted != 0
	info.Index = binary.LittleEndian.Uint64(h[12:20])
	info.Term = binary.LittleEndian.Uint64(h[20:28])
	info.CreatedAt = time.UnixMilli(int64(binary.LittleEndian.Uint64(h[28:36]))) // #nosec G115 -- written from a positive timestamp
	if info.Encrypted && sealer == nil {
		return info, fmt.Errorf("%w: snapshot is encrypted but no key is configured", ErrBadSnapshot)
	}
	rd := record.NewReader(r, snapHeaderSize)
	var n uint64
	for {
		typ, payload, err := rd.Next()
		if err != nil {
			return info, fmt.Errorf("%w: record %d: %v", ErrBadSnapshot, n, err)
		}
		if info.Encrypted {
			if payload, err = sealer.Open(nil, payload, snapAAD(info.Index, info.Term, n, typ)); err != nil {
				return info, fmt.Errorf("%w: record %d: %v", ErrBadSnapshot, n, err)
			}
		}
		switch typ {
		case snapKV:
			if len(payload) < 12 {
				return info, fmt.Errorf("%w: short record", ErrBadSnapshot)
			}
			exp := int64(binary.LittleEndian.Uint64(payload[0:8])) // #nosec G115 -- inverse of put
			kl := binary.LittleEndian.Uint32(payload[8:12])
			if int(kl) > len(payload)-12 || kl == 0 {
				return info, fmt.Errorf("%w: bad key length", ErrBadSnapshot)
			}
			if fn != nil {
				if err := fn(payload[12:12+kl], payload[12+kl:], exp); err != nil {
					return info, err
				}
			}
			n++
		case snapEnd:
			if len(payload) != 8 || binary.LittleEndian.Uint64(payload) != n {
				return info, fmt.Errorf("%w: record count mismatch", ErrBadSnapshot)
			}
			info.Records = n
			if _, _, err := rd.Next(); err != io.EOF {
				return info, fmt.Errorf("%w: trailing data after end record", ErrBadSnapshot)
			}
			return info, nil
		default:
			return info, fmt.Errorf("%w: unknown record type %d", ErrBadSnapshot, typ)
		}
	}
}

// ValidateSnapshotFile fully validates a snapshot file.
func ValidateSnapshotFile(path string, sealer *seal.Sealer) (SnapshotInfo, error) {
	f, err := os.Open(filepath.Clean(path))
	if err != nil {
		return SnapshotInfo{}, err
	}
	defer func() { _ = f.Close() }()
	return readSnapshot(f, sealer, nil)
}

// hashingReader computes a SHA-256 of everything read through it.
type hashingReader struct {
	r io.Reader
	h hash.Hash
}

func (hr *hashingReader) Read(p []byte) (int, error) {
	n, err := hr.r.Read(p)
	hr.h.Write(p[:n])
	return n, err
}

func newHashingReader(r io.Reader) *hashingReader { return &hashingReader{r: r, h: sha256.New()} }
