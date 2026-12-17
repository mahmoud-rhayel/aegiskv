// Package wal implements a segmented, checksummed, optionally encrypted
// write-ahead log.
//
// A WAL is a directory of segment files named "<seq>.wal" (16 hex digits).
// Each segment starts with a 16-byte header followed by record frames (see
// package record). Appends are buffered; Sync flushes and fsyncs, providing
// group commit when callers batch several appends per Sync.
//
// Crash recovery replays every segment in order. A damaged frame at the tail
// of the newest segment is classified with record.ClassifyDamage: a torn
// write is truncated away, while corruption followed by valid data aborts
// recovery with ErrCorrupt (silently truncating durable data could lose
// acknowledged writes and violate Raft's safety assumptions).
//
// When a sealer is configured every record payload is encrypted with
// AES-256-GCM and bound to (segment seq, file offset, record type) through
// the AAD, so records cannot be moved, reordered or replayed between files.
package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mahmoud-rhayel/aegiskv/internal/fsutil"
	"github.com/mahmoud-rhayel/aegiskv/internal/record"
	"github.com/mahmoud-rhayel/aegiskv/internal/seal"
)

const (
	headerSize     = 16
	version        = 1
	flagEncrypted  = 1 << 0
	segmentSuffix  = ".wal"
	defaultSegSize = 64 << 20
)

var magic = [8]byte{'A', 'E', 'G', 'I', 'S', 'W', 'A', 'L'}

var (
	// ErrCorrupt reports damage to durable log data.
	ErrCorrupt = errors.New("wal: corrupt log")
	// ErrKeyRequired reports an encrypted log opened without a key.
	ErrKeyRequired = errors.New("wal: segment is encrypted but no encryption key is configured")
	// ErrClosed reports use of a closed WAL.
	ErrClosed = errors.New("wal: closed")
)

// Record is a typed log record.
type Record struct {
	Type byte
	Data []byte
}

// Options configures a WAL.
type Options struct {
	Dir string
	// SegmentSize is the size after which a new segment is started.
	SegmentSize int64
	// Sealer enables encryption at rest when non-nil.
	Sealer *seal.Sealer
	// NoSync disables fsync (tests and benchmarks only).
	NoSync bool
	// OnRotate returns records written at the start of every new segment so
	// each segment is self-describing (e.g. current snapshot and hard state).
	OnRotate func() []Record
	// OnSync observes fsync latency.
	OnSync func(time.Duration)
	Logger *slog.Logger
}

// ReplayFunc receives every record in log order during Open.
type ReplayFunc func(seq uint64, r Record) error

// WAL is an append-only segmented log. It is safe for concurrent use.
type WAL struct {
	mu     sync.Mutex
	opts   Options
	seq    uint64 // active segment sequence
	f      *os.File
	bw     *bufio.Writer
	size   int64 // logical size of active segment (including buffered bytes)
	flags  byte
	closed bool
	buf    []byte
	frame  []byte
	// rotatePending forces a rotation before the next append, used when the
	// encryption setting changed since the active segment was created.
	rotatePending bool
	aad           [17]byte
	dirty         bool
}

// SegmentName returns the file name for a segment sequence number.
func SegmentName(seq uint64) string { return fmt.Sprintf("%016x%s", seq, segmentSuffix) }

// ListSegments returns the sorted segment sequence numbers present in dir.
func ListSegments(dir string) ([]uint64, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var seqs []uint64
	for _, e := range ents {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, segmentSuffix) {
			continue
		}
		seq, err := strconv.ParseUint(strings.TrimSuffix(name, segmentSuffix), 16, 64)
		if err != nil {
			continue
		}
		seqs = append(seqs, seq)
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	return seqs, nil
}

// Open opens (or initialises) the WAL in opts.Dir, replaying every record.
func Open(opts Options, replay ReplayFunc) (*WAL, error) {
	if opts.SegmentSize <= 0 {
		opts.SegmentSize = defaultSegSize
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if err := fsutil.MkdirAll(opts.Dir); err != nil {
		return nil, fmt.Errorf("wal: create dir: %w", err)
	}
	w := &WAL{opts: opts}
	if opts.Sealer != nil {
		w.flags = flagEncrypted
	}
	seqs, err := ListSegments(opts.Dir)
	if err != nil {
		return nil, fmt.Errorf("wal: list segments: %w", err)
	}
	for i, seq := range seqs {
		last := i == len(seqs)-1
		end, err := w.replaySegment(seq, last, replay)
		if err != nil {
			return nil, err
		}
		if last {
			if end < 0 {
				// Header itself was torn: segment was being created at crash.
				if err := os.Remove(w.path(seq)); err != nil {
					return nil, fmt.Errorf("wal: remove torn segment: %w", err)
				}
				seqs = seqs[:i]
				break
			}
			if err := w.openForAppend(seq, end); err != nil {
				return nil, err
			}
		}
	}
	if w.f == nil {
		next := uint64(1)
		if len(seqs) > 0 {
			next = seqs[len(seqs)-1] + 1
		}
		if err := w.createSegment(next); err != nil {
			return nil, err
		}
	}
	return w, nil
}

func (w *WAL) path(seq uint64) string { return filepath.Join(w.opts.Dir, SegmentName(seq)) }

func encodeHeader(flags byte) []byte {
	h := make([]byte, headerSize)
	copy(h[0:8], magic[:])
	h[8] = version
	h[9] = flags
	binary.LittleEndian.PutUint32(h[12:16], crc32.ChecksumIEEE(h[0:12]))
	return h
}

func decodeHeader(h []byte) (flags byte, err error) {
	if len(h) != headerSize || string(h[0:8]) != string(magic[:]) {
		return 0, fmt.Errorf("%w: bad segment magic", ErrCorrupt)
	}
	if binary.LittleEndian.Uint32(h[12:16]) != crc32.ChecksumIEEE(h[0:12]) {
		return 0, fmt.Errorf("%w: segment header checksum mismatch", ErrCorrupt)
	}
	if h[8] != version {
		return 0, fmt.Errorf("wal: unsupported segment version %d", h[8])
	}
	return h[9], nil
}

func (w *WAL) aadFor(seq uint64, off int64, typ byte) []byte {
	binary.LittleEndian.PutUint64(w.aad[0:8], seq)
	binary.LittleEndian.PutUint64(w.aad[8:16], uint64(off)) // #nosec G115 -- file offsets are non-negative
	w.aad[16] = typ
	return w.aad[:]
}

// replaySegment replays one segment and returns the offset of the end of the
// last valid frame. For the last segment a torn tail is tolerated; a return
// value of -1 means the header itself was incomplete.
func (w *WAL) replaySegment(seq uint64, last bool, replay ReplayFunc) (int64, error) {
	f, err := os.Open(w.path(seq)) // #nosec G304 -- path derived from segment sequence number
	if err != nil {
		return 0, fmt.Errorf("wal: open segment: %w", err)
	}
	defer func() { _ = f.Close() }()

	hdr := make([]byte, headerSize)
	if n, err := io.ReadFull(f, hdr); err != nil {
		if last && (err == io.EOF || err == io.ErrUnexpectedEOF) {
			w.opts.Logger.Warn("wal: discarding segment with torn header", "segment", seq, "bytes", n)
			return -1, nil
		}
		return 0, fmt.Errorf("%w: segment %d header: %v", ErrCorrupt, seq, err)
	}
	flags, err := decodeHeader(hdr)
	if err != nil {
		return 0, fmt.Errorf("segment %d: %w", seq, err)
	}
	encrypted := flags&flagEncrypted != 0
	if encrypted && w.opts.Sealer == nil {
		return 0, ErrKeyRequired
	}

	rd := record.NewReader(f, headerSize)
	for {
		off := rd.Offset()
		typ, payload, err := rd.Next()
		if err == io.EOF {
			return off, nil
		}
		if err != nil {
			damage, cerr := record.ClassifyDamage(f, off)
			if cerr != nil {
				return 0, fmt.Errorf("wal: classify damage: %w", cerr)
			}
			if last && damage == record.DamageTornTail {
				w.opts.Logger.Warn("wal: truncating torn tail", "segment", seq, "offset", off, "cause", err)
				return off, nil
			}
			return 0, fmt.Errorf("%w: segment %d offset %d: %v (%s)", ErrCorrupt, seq, off, err, damage)
		}
		if encrypted {
			pt, err := w.opts.Sealer.Open(nil, payload, w.aadFor(seq, off, typ))
			if err != nil {
				return 0, fmt.Errorf("%w: segment %d offset %d: %v", ErrCorrupt, seq, off, err)
			}
			payload = pt
		}
		if err := replay(seq, Record{Type: typ, Data: payload}); err != nil {
			return 0, err
		}
	}
}

func (w *WAL) openForAppend(seq uint64, end int64) error {
	f, err := os.OpenFile(w.path(seq), os.O_RDWR, 0o600) // #nosec G304 -- path derived from segment sequence number
	if err != nil {
		return fmt.Errorf("wal: open for append: %w", err)
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	if st.Size() != end {
		if err := f.Truncate(end); err != nil {
			_ = f.Close()
			return fmt.Errorf("wal: truncate torn tail: %w", err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return err
		}
	}
	// The flags of the existing segment govern its records; if encryption
	// was enabled or disabled since, rotate so the new setting takes effect.
	hdr := make([]byte, headerSize)
	if _, err := f.ReadAt(hdr, 0); err != nil {
		_ = f.Close()
		return err
	}
	flags, _ := decodeHeader(hdr)
	if _, err := f.Seek(end, io.SeekStart); err != nil {
		_ = f.Close()
		return err
	}
	w.seq, w.f, w.size = seq, f, end
	w.bw = bufio.NewWriterSize(f, 256<<10)
	// Rotate lazily (on the next append) so OnRotate observes the caller's
	// fully rebuilt state rather than a half-replayed one.
	w.rotatePending = flags != w.flags
	return nil
}

func (w *WAL) createSegment(seq uint64) error {
	p := w.path(seq)
	f, err := os.OpenFile(p, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600) // #nosec G304 -- path derived from segment sequence number
	if err != nil {
		return fmt.Errorf("wal: create segment: %w", err)
	}
	if _, err := f.Write(encodeHeader(w.flags)); err != nil {
		_ = f.Close()
		return err
	}
	if !w.opts.NoSync {
		if err := f.Sync(); err != nil {
			_ = f.Close()
			return err
		}
		if err := fsutil.SyncDir(w.opts.Dir); err != nil {
			_ = f.Close()
			return err
		}
	}
	w.seq, w.f, w.size = seq, f, headerSize
	w.bw = bufio.NewWriterSize(f, 256<<10)
	return nil
}

// Append buffers records in the active segment. All records of one call land
// in the same segment. Records are durable only after Sync.
func (w *WAL) Append(recs ...Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if w.size >= w.opts.SegmentSize || w.rotatePending {
		w.rotatePending = false
		if err := w.rotateLocked(); err != nil {
			return err
		}
	}
	return w.appendLocked(recs)
}

func (w *WAL) appendLocked(recs []Record) error {
	for _, r := range recs {
		payload := r.Data
		if w.opts.Sealer != nil {
			w.buf = w.opts.Sealer.Seal(w.buf[:0], r.Data, w.aadFor(w.seq, w.size, r.Type))
			payload = w.buf
		}
		w.frame = record.AppendFrame(w.frame[:0], r.Type, payload)
		if _, err := w.bw.Write(w.frame); err != nil {
			return fmt.Errorf("wal: write: %w", err)
		}
		w.size += int64(len(w.frame))
		w.dirty = true
	}
	return nil
}

func (w *WAL) rotateLocked() error {
	if err := w.syncLocked(); err != nil {
		return err
	}
	if err := w.f.Close(); err != nil {
		return fmt.Errorf("wal: close segment: %w", err)
	}
	if err := w.createSegment(w.seq + 1); err != nil {
		return err
	}
	if w.opts.OnRotate != nil {
		if err := w.appendLocked(w.opts.OnRotate()); err != nil {
			return err
		}
	}
	return w.syncLocked()
}

// Sync flushes buffered records and fsyncs the active segment.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	return w.syncLocked()
}

func (w *WAL) syncLocked() error {
	if !w.dirty {
		return nil
	}
	if err := w.bw.Flush(); err != nil {
		return fmt.Errorf("wal: flush: %w", err)
	}
	if !w.opts.NoSync {
		start := time.Now()
		if err := w.f.Sync(); err != nil {
			return fmt.Errorf("wal: fsync: %w", err)
		}
		if w.opts.OnSync != nil {
			w.opts.OnSync(time.Since(start))
		}
	}
	w.dirty = false
	return nil
}

// Rotate forces the start of a new segment.
func (w *WAL) Rotate() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	return w.rotateLocked()
}

// ActiveSegment returns the sequence number of the segment receiving appends.
func (w *WAL) ActiveSegment() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.seq
}

// RemoveSegmentsBefore deletes all segments with a sequence number lower than
// seq. The active segment is never removed.
func (w *WAL) RemoveSegmentsBefore(seq uint64) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if seq > w.seq {
		seq = w.seq
	}
	seqs, err := ListSegments(w.opts.Dir)
	if err != nil {
		return 0, err
	}
	removed := 0
	for _, s := range seqs {
		if s >= seq {
			break
		}
		if err := os.Remove(w.path(s)); err != nil {
			return removed, fmt.Errorf("wal: remove segment %d: %w", s, err)
		}
		removed++
	}
	if removed > 0 && !w.opts.NoSync {
		if err := fsutil.SyncDir(w.opts.Dir); err != nil {
			return removed, err
		}
	}
	return removed, nil
}

// Size returns the total on-disk size of all segments.
func (w *WAL) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	seqs, err := ListSegments(w.opts.Dir)
	if err != nil {
		return 0
	}
	var total int64
	for _, s := range seqs {
		if s == w.seq {
			total += w.size
			continue
		}
		if st, err := os.Stat(w.path(s)); err == nil {
			total += st.Size()
		}
	}
	return total
}

// Close syncs and closes the WAL.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	err := w.syncLocked()
	if cerr := w.f.Close(); err == nil {
		err = cerr
	}
	w.closed = true
	return err
}

// Dir returns the WAL directory.
func (w *WAL) Dir() string { return w.opts.Dir }
