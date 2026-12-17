// Package bitcask implements AegisKV's state-machine storage engine: a
// log-structured hash table in the style of Bitcask (Sheehy & Smith, 2010)
// with an ordered in-memory key directory.
//
// Data lives in append-only data files of checksummed (and optionally
// AES-256-GCM sealed) records. An in-memory B-tree ("keydir") maps every live
// key to the location of its latest record, so a read is a single positioned
// read. The B-tree keeps keys ordered, enabling prefix scans and cheap
// copy-on-write point-in-time views for snapshots.
//
// Every record carries the Raft log index that produced it ("seq"). Recovery
// resolves each key to its highest-seq record regardless of file order, which
// makes compaction (merge) and snapshot restore free of ordering subtleties,
// and the maximum seq doubles as the persisted applied index.
//
// Durability: the Raft WAL is the source of truth, so data-file appends are
// not fsynced per write by default. After a crash the engine truncates torn
// tails of unsealed files and the Raft layer replays the missing suffix of
// the log. Sealed (immutable) files end with a footer; any damage inside them
// is reported as ErrCorrupt rather than silently truncated.
package bitcask

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/btree"

	"github.com/mahmoud-rhayel/aegiskv/internal/fsutil"
	"github.com/mahmoud-rhayel/aegiskv/internal/record"
	"github.com/mahmoud-rhayel/aegiskv/internal/seal"
)

// Limits enforced by the engine (the API layer enforces the same bounds and
// returns friendly errors before requests reach Raft).
const (
	MaxKeySize   = 1 << 10
	MaxValueSize = 1 << 20
)

const (
	dataSuffix   = ".data"
	hintSuffix   = ".hint"
	mergeTmpDir  = "merge.tmp"
	mergeMfst    = "MERGE.manifest"
	defaultMaxFS = 64 << 20
)

var (
	// ErrClosed reports use of a closed store.
	ErrClosed = errors.New("bitcask: store closed")
	// ErrKeyRequired reports encrypted files opened without a key.
	ErrKeyRequired = errors.New("bitcask: data is encrypted but no encryption key is configured")
	// ErrTooLarge reports a key or value exceeding engine limits.
	ErrTooLarge = errors.New("bitcask: key or value too large")
	// ErrEmptyKey reports an empty key.
	ErrEmptyKey = errors.New("bitcask: empty key")
	// ErrBusy is returned by TryView while a merge is running.
	ErrBusy = errors.New("bitcask: merge in progress")
)

// Options configures a Store.
type Options struct {
	Dir string
	// MaxFileSize is the size at which the active data file is sealed.
	MaxFileSize int64
	// Sealer enables encryption at rest for new files when non-nil.
	Sealer *seal.Sealer
	// SyncWrites fsyncs after every Apply. Not needed under Raft, where the
	// replicated log provides durability.
	SyncWrites bool
	// MergeMinDeadBytes and MergeDeadRatio control NeedsMerge.
	MergeMinDeadBytes int64
	MergeDeadRatio    float64
	Logger            *slog.Logger
	// Now is the clock used for TTL evaluation (overridable in tests).
	Now func() time.Time
}

// OpType is the kind of a mutation.
type OpType uint8

// Mutation kinds.
const (
	OpPut OpType = iota + 1
	OpDelete
)

// Op is one mutation applied at Raft index Seq.
type Op struct {
	Type     OpType
	Key      []byte
	Value    []byte
	ExpireAt int64 // Unix ms; 0 = no expiry
	Seq      uint64
}

// KV is a key/value pair returned by Scan.
type KV struct {
	Key      []byte
	Value    []byte
	ExpireAt int64
}

// Stats describes the engine's footprint.
type Stats struct {
	Keys       int
	Files      int
	TotalBytes int64
	DeadBytes  int64
	MaxSeq     uint64
}

type item struct {
	key      string
	fileID   uint32
	offset   int64
	size     uint32
	seq      uint64
	expireAt int64
	tomb     bool // used only while loading
}

func itemLess(a, b *item) bool { return a.key < b.key }

type dataFile struct {
	id        uint32
	f         *os.File
	encrypted bool
	size      int64
	dead      int64
}

// Store is a Bitcask storage engine instance. It is safe for concurrent use;
// writes are serialised internally.
type Store struct {
	opts Options

	// Lock order: fileGuard -> writeMu -> mu.
	fileGuard sync.RWMutex // merge (W) vs point-in-time views (R)
	writeMu   sync.Mutex   // serialises appends and rotation
	mu        sync.RWMutex // guards everything below

	keydir *btree.BTreeG[*item]
	files  map[uint32]*dataFile
	active *dataFile
	nextID uint32
	maxSeq uint64
	total  int64
	dead   int64
	closed bool

	wbuf []byte
	ebuf []byte
	aad  []byte
}

func (s *Store) now() int64 { return s.opts.Now().UnixMilli() }

func dataName(id uint32) string { return fmt.Sprintf("%08x%s", id, dataSuffix) }
func hintName(id uint32) string { return fmt.Sprintf("%08x%s", id, hintSuffix) }

func listIDs(dir, suffix string) ([]uint32, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var ids []uint32
	for _, e := range ents {
		n := e.Name()
		if e.IsDir() || !strings.HasSuffix(n, suffix) {
			continue
		}
		v, err := strconv.ParseUint(strings.TrimSuffix(n, suffix), 16, 32)
		if err != nil {
			continue
		}
		ids = append(ids, uint32(v))
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}

// Open opens or creates a store, recovering from any interrupted merge and
// repairing torn tails left by a crash.
func Open(opts Options) (*Store, error) {
	if opts.MaxFileSize <= 0 {
		opts.MaxFileSize = defaultMaxFS
	}
	if opts.MergeMinDeadBytes <= 0 {
		opts.MergeMinDeadBytes = 32 << 20
	}
	if opts.MergeDeadRatio <= 0 {
		opts.MergeDeadRatio = 0.5
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if err := fsutil.MkdirAll(opts.Dir); err != nil {
		return nil, fmt.Errorf("bitcask: create dir: %w", err)
	}
	if err := recoverMerge(opts.Dir, opts.Logger); err != nil {
		return nil, err
	}
	s := &Store{
		opts:   opts,
		keydir: btree.NewG(32, itemLess),
		files:  map[uint32]*dataFile{},
	}
	ids, err := listIDs(opts.Dir, dataSuffix)
	if err != nil {
		return nil, fmt.Errorf("bitcask: list files: %w", err)
	}
	for _, id := range ids {
		if err := s.loadFile(id); err != nil {
			s.closeFiles()
			return nil, err
		}
		if id >= s.nextID {
			s.nextID = id + 1
		}
	}
	// Drop tombstones now that every file has been considered.
	var tombs []*item
	s.keydir.Ascend(func(it *item) bool {
		if it.tomb {
			tombs = append(tombs, it)
		}
		return true
	})
	for _, it := range tombs {
		s.keydir.Delete(it)
		s.addDead(it.fileID, int64(it.size))
	}
	if s.nextID == 0 {
		s.nextID = 1
	}
	if err := s.newActive(); err != nil {
		s.closeFiles()
		return nil, err
	}
	return s, nil
}

func (s *Store) path(name string) string { return filepath.Join(s.opts.Dir, name) }

func (s *Store) addDead(fileID uint32, n int64) {
	if df, ok := s.files[fileID]; ok {
		df.dead += n
	}
	s.dead += n
}

// consider merges a loaded record into the keydir using highest-seq-wins.
func (s *Store) consider(it *item) {
	cur, ok := s.keydir.Get(it)
	if !ok {
		s.keydir.ReplaceOrInsert(it)
		return
	}
	if it.seq > cur.seq || (it.seq == cur.seq && it.fileID > cur.fileID) {
		s.keydir.ReplaceOrInsert(it)
		s.addDead(cur.fileID, int64(cur.size))
		return
	}
	s.addDead(it.fileID, int64(it.size))
}

func (s *Store) loadFile(id uint32) error {
	p := s.path(dataName(id))
	f, err := os.OpenFile(p, os.O_RDWR, 0o600) // #nosec G304 -- path built from validated file id
	if err != nil {
		return fmt.Errorf("bitcask: open %s: %w", p, err)
	}
	hdr := make([]byte, fileHeaderSize)
	if _, err := f.ReadAt(hdr, 0); err != nil {
		// A crash while creating the file: nothing was ever written to it.
		_ = f.Close()
		s.opts.Logger.Warn("bitcask: removing data file with torn header", "file", id)
		return os.Remove(p)
	}
	flags, err := decodeFileHeader(dataMagic, hdr)
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("file %08x: %w", id, err)
	}
	df := &dataFile{id: id, f: f, encrypted: flags&flagEncrypted != 0}
	if df.encrypted && s.opts.Sealer == nil {
		_ = f.Close()
		return ErrKeyRequired
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	df.size = st.Size()
	s.files[id] = df
	s.total += df.size

	if ok := s.loadHint(df); ok {
		return nil
	}
	return s.scanFile(df)
}

func (s *Store) openPayload(df *dataFile, kind byte, off int64, typ byte, payload []byte) ([]byte, error) {
	if !df.encrypted {
		return payload, nil
	}
	s.aad = recordAAD(s.aad, kind, df.id, off, typ)
	return s.opts.Sealer.Open(nil, payload, s.aad)
}

func (s *Store) scanFile(df *dataFile) error {
	rd := record.NewReader(io.NewSectionReader(df.f, fileHeaderSize, df.size-fileHeaderSize), fileHeaderSize)
	sealed := false
	records := 0
	for {
		off := rd.Offset()
		typ, payload, err := rd.Next()
		if err != nil {
			if err == io.EOF {
				break
			}
			damage, cerr := record.ClassifyDamage(df.f, off)
			if cerr != nil {
				return cerr
			}
			if sealed || damage != record.DamageTornTail {
				return fmt.Errorf("%w: file %08x offset %d: %v (%s)", ErrCorrupt, df.id, off, err, damage)
			}
			s.opts.Logger.Warn("bitcask: truncating torn tail", "file", df.id, "offset", off, "cause", err)
			if err := df.f.Truncate(off); err != nil {
				return fmt.Errorf("bitcask: truncate: %w", err)
			}
			s.total -= df.size - off
			df.size = off
			break
		}
		if sealed {
			return fmt.Errorf("%w: file %08x has records after its footer", ErrCorrupt, df.id)
		}
		pt, err := s.openPayload(df, 'd', off, typ, payload)
		if err != nil {
			return fmt.Errorf("%w: file %08x offset %d: %v", ErrCorrupt, df.id, off, err)
		}
		size := uint32(record.FrameSize(len(payload))) // #nosec G115 -- frames are bounded by record.MaxPayload
		records++
		switch typ {
		case recPut, recDelete:
			e, err := decodeEntry(pt)
			if err != nil {
				return fmt.Errorf("file %08x offset %d: %w", df.id, off, err)
			}
			if e.seq > s.maxSeq {
				s.maxSeq = e.seq
			}
			s.consider(&item{
				key: string(e.key), fileID: df.id, offset: off, size: size,
				seq: e.seq, expireAt: e.expireAt, tomb: typ == recDelete,
			})
		case recMeta:
			e, err := decodeEntry(pt)
			if err != nil {
				return fmt.Errorf("file %08x offset %d: %w", df.id, off, err)
			}
			if e.seq > s.maxSeq {
				s.maxSeq = e.seq
			}
			s.addDead(df.id, int64(size))
		case recFooter:
			sealed = true
			s.addDead(df.id, int64(size))
		default:
			return fmt.Errorf("%w: file %08x offset %d: unknown record type %d", ErrCorrupt, df.id, off, typ)
		}
	}
	if !sealed {
		if records == 0 {
			// An empty file left behind by a crash; remove it.
			_ = df.f.Close()
			delete(s.files, df.id)
			s.total -= df.size
			return os.Remove(s.path(dataName(df.id)))
		}
		// Seal the recovered file so future damage is detected as corruption.
		if err := s.writeFooter(df); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) writeFooter(df *dataFile) error {
	payload := encodeEntry(nil, entry{seq: s.maxSeq})
	if df.encrypted {
		s.aad = recordAAD(s.aad, 'd', df.id, df.size, recFooter)
		payload = s.opts.Sealer.Seal(nil, payload, s.aad)
	}
	frame := record.AppendFrame(nil, recFooter, payload)
	if _, err := df.f.WriteAt(frame, df.size); err != nil {
		return fmt.Errorf("bitcask: write footer: %w", err)
	}
	if err := df.f.Sync(); err != nil {
		return fmt.Errorf("bitcask: fsync: %w", err)
	}
	df.size += int64(len(frame))
	s.total += int64(len(frame))
	s.addDead(df.id, int64(len(frame)))
	return nil
}

func (s *Store) newActive() error {
	id := s.nextID
	s.nextID++
	p := s.path(dataName(id))
	f, err := os.OpenFile(p, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600) // #nosec G304 -- path built from file id
	if err != nil {
		return fmt.Errorf("bitcask: create data file: %w", err)
	}
	var flags byte
	if s.opts.Sealer != nil {
		flags = flagEncrypted
	}
	h := encodeFileHeader(dataMagic, flags)
	if _, err := f.Write(h); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := fsutil.SyncDir(s.opts.Dir); err != nil {
		_ = f.Close()
		return err
	}
	df := &dataFile{id: id, f: f, encrypted: flags != 0, size: int64(len(h))}
	s.files[id] = df
	s.active = df
	s.total += df.size
	return nil
}

// rotate seals the active file and starts a new one. Caller holds writeMu.
func (s *Store) rotate() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.writeFooter(s.active); err != nil {
		return err
	}
	return s.newActive()
}

func (s *Store) expired(it *item, now int64) bool {
	return it.expireAt != 0 && now >= it.expireAt
}

// readLocked fetches and verifies the record an item points to. Caller holds
// mu (read or write).
func (s *Store) readLocked(it *item) (entry, error) {
	df, ok := s.files[it.fileID]
	if !ok {
		return entry{}, fmt.Errorf("%w: keydir references missing file %08x", ErrCorrupt, it.fileID)
	}
	buf := make([]byte, it.size)
	if _, err := df.f.ReadAt(buf, it.offset); err != nil {
		return entry{}, fmt.Errorf("bitcask: read: %w", err)
	}
	typ, payload, err := record.Parse(buf)
	if err != nil {
		return entry{}, fmt.Errorf("%w: file %08x offset %d: %v", ErrCorrupt, it.fileID, it.offset, err)
	}
	if df.encrypted {
		aad := recordAAD(nil, 'd', df.id, it.offset, typ)
		payload, err = s.opts.Sealer.Open(nil, payload, aad)
		if err != nil {
			return entry{}, fmt.Errorf("%w: file %08x offset %d: %v", ErrCorrupt, it.fileID, it.offset, err)
		}
	}
	e, err := decodeEntry(payload)
	if err != nil {
		return entry{}, err
	}
	if string(e.key) != it.key {
		return entry{}, fmt.Errorf("%w: record key mismatch at file %08x offset %d", ErrCorrupt, it.fileID, it.offset)
	}
	return e, nil
}

// Get returns the value for key. Expired keys are reported as not found.
func (s *Store) Get(key []byte) (value []byte, expireAt int64, found bool, err error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, 0, false, ErrClosed
	}
	it, ok := s.keydir.Get(&item{key: string(key)})
	if !ok || s.expired(it, s.now()) {
		return nil, 0, false, nil
	}
	e, err := s.readLocked(it)
	if err != nil {
		return nil, 0, false, err
	}
	return e.value, e.expireAt, true, nil
}

func validateOp(op *Op) error {
	if len(op.Key) == 0 {
		return ErrEmptyKey
	}
	if len(op.Key) > MaxKeySize || len(op.Value) > MaxValueSize {
		return ErrTooLarge
	}
	return nil
}

// Apply appends a batch of mutations and returns, per op, whether the key
// held a live (unexpired) value beforehand. Any error is fatal for the
// replica: the caller must stop applying (fail-stop) rather than diverge.
func (s *Store) Apply(ops []Op) ([]bool, error) {
	for i := range ops {
		if err := validateOp(&ops[i]); err != nil {
			return nil, err
		}
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed {
		return nil, ErrClosed
	}
	if s.active.size >= s.opts.MaxFileSize {
		if err := s.rotate(); err != nil {
			return nil, err
		}
	}
	df := s.active
	base := df.size
	buf := s.wbuf[:0]
	type loc struct {
		off  int64
		size uint32
	}
	locs := make([]loc, len(ops))
	for i := range ops {
		op := &ops[i]
		typ := recPut
		e := entry{seq: op.Seq, expireAt: op.ExpireAt, key: op.Key, value: op.Value}
		if op.Type == OpDelete {
			typ = recDelete
			e.value, e.expireAt = nil, 0
		}
		off := base + int64(len(buf))
		payload := encodeEntry(s.ebuf[:0], e)
		if df.encrypted {
			s.aad = recordAAD(s.aad, 'd', df.id, off, typ)
			payload = s.opts.Sealer.Seal(nil, payload, s.aad)
		}
		start := len(buf)
		buf = record.AppendFrame(buf, typ, payload)
		locs[i] = loc{off: off, size: uint32(len(buf) - start)} // #nosec G115 -- frame bounded by record.MaxPayload
	}
	s.wbuf = buf
	if _, err := df.f.WriteAt(buf, base); err != nil {
		return nil, fmt.Errorf("bitcask: write: %w", err)
	}
	if s.opts.SyncWrites {
		if err := df.f.Sync(); err != nil {
			return nil, fmt.Errorf("bitcask: fsync: %w", err)
		}
	}

	existed := make([]bool, len(ops))
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	df.size += int64(len(buf))
	s.total += int64(len(buf))
	for i := range ops {
		op := &ops[i]
		probe := &item{key: string(op.Key)}
		if cur, ok := s.keydir.Get(probe); ok {
			existed[i] = !s.expired(cur, now)
			s.addDead(cur.fileID, int64(cur.size))
		}
		if op.Type == OpDelete {
			s.keydir.Delete(probe)
			s.addDead(df.id, int64(locs[i].size))
		} else {
			s.keydir.ReplaceOrInsert(&item{
				key: probe.key, fileID: df.id, offset: locs[i].off, size: locs[i].size,
				seq: op.Seq, expireAt: op.ExpireAt,
			})
		}
		if op.Seq > s.maxSeq {
			s.maxSeq = op.Seq
		}
	}
	return existed, nil
}

// MarkApplied durably records that every log index up to seq has been
// applied, for entries that produced no data record (e.g. Raft no-ops).
func (s *Store) MarkApplied(seq uint64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if seq <= s.maxSeq {
		return nil
	}
	df := s.active
	payload := encodeEntry(nil, entry{seq: seq})
	if df.encrypted {
		s.aad = recordAAD(s.aad, 'd', df.id, df.size, recMeta)
		payload = s.opts.Sealer.Seal(nil, payload, s.aad)
	}
	frame := record.AppendFrame(nil, recMeta, payload)
	if _, err := df.f.WriteAt(frame, df.size); err != nil {
		return fmt.Errorf("bitcask: write meta: %w", err)
	}
	df.size += int64(len(frame))
	s.total += int64(len(frame))
	s.addDead(df.id, int64(len(frame)))
	s.maxSeq = seq
	return nil
}

// AppliedSeq returns the highest Raft index reflected in the store.
func (s *Store) AppliedSeq() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.maxSeq
}

// Scan returns up to limit live keys with the given prefix, in order, starting
// after startAfter. more reports whether further matching keys exist.
func (s *Store) Scan(prefix, startAfter []byte, limit int, keysOnly bool) (out []KV, more bool, err error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, false, ErrClosed
	}
	pfx := string(prefix)
	pivot := pfx
	if len(startAfter) > 0 && string(startAfter) >= pivot {
		pivot = string(startAfter) + "\x00"
	}
	now := s.now()
	s.keydir.AscendGreaterOrEqual(&item{key: pivot}, func(it *item) bool {
		if !strings.HasPrefix(it.key, pfx) {
			return false
		}
		if s.expired(it, now) {
			return true
		}
		if len(out) >= limit {
			more = true
			return false
		}
		kv := KV{Key: []byte(it.key), ExpireAt: it.expireAt}
		if !keysOnly {
			e, rerr := s.readLocked(it)
			if rerr != nil {
				err = rerr
				return false
			}
			kv.Value = e.value
		}
		out = append(out, kv)
		return true
	})
	return out, more, err
}

// Len returns the number of keys in the keydir (including expired keys that
// have not yet been compacted away).
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.keydir.Len()
}

// Stats returns size statistics.
func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return Stats{Keys: s.keydir.Len(), Files: len(s.files), TotalBytes: s.total, DeadBytes: s.dead, MaxSeq: s.maxSeq}
}

// NeedsMerge reports whether enough space is reclaimable to justify a merge.
func (s *Store) NeedsMerge() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.dead >= s.opts.MergeMinDeadBytes && float64(s.dead) >= s.opts.MergeDeadRatio*float64(s.total)
}

// Sync flushes the active data file to stable storage.
func (s *Store) Sync() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ErrClosed
	}
	return s.active.f.Sync()
}

func (s *Store) closeFiles() {
	for _, df := range s.files {
		_ = df.f.Close()
	}
}

// Close seals the active file and releases all resources.
func (s *Store) Close() error {
	s.fileGuard.Lock()
	defer s.fileGuard.Unlock()
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var err error
	if s.active.size > fileHeaderSize {
		err = s.writeFooter(s.active)
	} else {
		_ = s.active.f.Close()
		delete(s.files, s.active.id)
		if rerr := os.Remove(s.path(dataName(s.active.id))); rerr != nil && err == nil {
			err = rerr
		}
	}
	s.closeFiles()
	return err
}
