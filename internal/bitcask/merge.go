package bitcask

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"

	"github.com/mahmoud-rhayel/aegiskv/internal/fsutil"
	"github.com/mahmoud-rhayel/aegiskv/internal/record"
)

// MergeStats summarises a completed merge.
type MergeStats struct {
	InputFiles   int
	OutputFiles  int
	BytesBefore  int64
	BytesAfter   int64
	LiveRecords  int
	ExpiredKeys  int
	ReclaimedPct float64
}

type manifest struct {
	Old []uint32 `json:"old"`
	New []uint32 `json:"new"`
}

// recoverMerge completes or rolls back a merge interrupted by a crash.
//
// Protocol: merge output is written to merge.tmp/. Only when every output
// file is complete and fsynced is MERGE.manifest written (atomically) to the
// data directory. The manifest is the commit point: if it exists the merge is
// rolled forward (outputs moved in, inputs deleted); otherwise any partial
// output is discarded. Both directions are idempotent.
func recoverMerge(dir string, log *slog.Logger) error {
	mp := filepath.Join(dir, mergeMfst)
	tmp := filepath.Join(dir, mergeTmpDir)
	raw, err := os.ReadFile(mp) // #nosec G304 -- fixed file name inside the data dir
	if errors.Is(err, os.ErrNotExist) {
		if _, statErr := os.Stat(tmp); statErr == nil {
			log.Warn("bitcask: discarding incomplete merge output")
			return os.RemoveAll(tmp)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("bitcask: read merge manifest: %w", err)
	}
	var m manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return fmt.Errorf("%w: merge manifest: %v", ErrCorrupt, err)
	}
	log.Warn("bitcask: completing interrupted merge", "inputs", len(m.Old), "outputs", len(m.New))
	if err := installMergeOutputs(dir, m); err != nil {
		return err
	}
	return finishMerge(dir)
}

func installMergeOutputs(dir string, m manifest) error {
	tmp := filepath.Join(dir, mergeTmpDir)
	for _, id := range m.New {
		for _, name := range []string{dataName(id), hintName(id)} {
			src := filepath.Join(tmp, name)
			if _, err := os.Stat(src); err == nil {
				if err := os.Rename(src, filepath.Join(dir, name)); err != nil {
					return fmt.Errorf("bitcask: install merge output: %w", err)
				}
			}
		}
	}
	for _, id := range m.Old {
		for _, name := range []string{dataName(id), hintName(id)} {
			if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("bitcask: remove merged input: %w", err)
			}
		}
	}
	return fsutil.SyncDir(dir)
}

func finishMerge(dir string) error {
	if err := os.Remove(filepath.Join(dir, mergeMfst)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.RemoveAll(filepath.Join(dir, mergeTmpDir)); err != nil {
		return err
	}
	return fsutil.SyncDir(dir)
}

// mergeWriter produces merged data files plus matching hint files.
type mergeWriter struct {
	s       *Store
	dir     string
	cur     *outFile
	outputs []*outFile
	aad     []byte
}

type outFile struct {
	id    uint32
	data  *os.File
	hint  *os.File
	size  int64
	hsize int64
	enc   bool
	seq   uint64
}

func (w *mergeWriter) open() error {
	w.s.mu.Lock()
	id := w.s.nextID
	w.s.nextID++
	w.s.mu.Unlock()
	data, err := os.OpenFile(filepath.Join(w.dir, dataName(id)), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600) // #nosec G304 -- path built from file id
	if err != nil {
		return err
	}
	hint, err := os.OpenFile(filepath.Join(w.dir, hintName(id)), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600) // #nosec G304 -- path built from file id
	if err != nil {
		_ = data.Close()
		return err
	}
	var flags byte
	if w.s.opts.Sealer != nil {
		flags = flagEncrypted
	}
	if _, err := data.Write(encodeFileHeader(dataMagic, flags)); err != nil {
		return err
	}
	if _, err := hint.Write(encodeFileHeader(hintMagic, flags)); err != nil {
		return err
	}
	w.cur = &outFile{id: id, data: data, hint: hint, size: fileHeaderSize, hsize: fileHeaderSize, enc: flags != 0}
	w.outputs = append(w.outputs, w.cur)
	return nil
}

func (w *mergeWriter) frame(kind byte, f *outFile, off int64, typ byte, payload []byte) []byte {
	if f.enc {
		w.aad = recordAAD(w.aad, kind, f.id, off, typ)
		payload = w.s.opts.Sealer.Seal(nil, payload, w.aad)
	}
	return record.AppendFrame(nil, typ, payload)
}

// write appends a live record and returns its new location.
func (w *mergeWriter) write(e entry) (uint32, int64, uint32, error) {
	if w.cur == nil || w.cur.size >= w.s.opts.MaxFileSize {
		if err := w.sealCurrent(); err != nil {
			return 0, 0, 0, err
		}
		if err := w.open(); err != nil {
			return 0, 0, 0, err
		}
	}
	f := w.cur
	off := f.size
	fr := w.frame('d', f, off, recPut, encodeEntry(nil, e))
	if _, err := f.data.Write(fr); err != nil {
		return 0, 0, 0, err
	}
	f.size += int64(len(fr))
	size := uint32(len(fr)) // #nosec G115 -- frame bounded by record.MaxPayload
	h := w.frame('h', f, f.hsize, hintEntry, encodeHint(nil, hint{
		seq: e.seq, expireAt: e.expireAt, offset: off, size: size, key: e.key,
	}))
	if _, err := f.hint.Write(h); err != nil {
		return 0, 0, 0, err
	}
	f.hsize += int64(len(h))
	if e.seq > f.seq {
		f.seq = e.seq
	}
	return f.id, off, size, nil
}

// sealCurrent writes the trailing meta/footer/hint-end records and fsyncs.
func (w *mergeWriter) sealCurrent() error {
	f := w.cur
	if f == nil {
		return nil
	}
	w.cur = nil
	seq := f.seq
	for _, typ := range []byte{recMeta, recFooter} {
		fr := w.frame('d', f, f.size, typ, encodeEntry(nil, entry{seq: seq}))
		if _, err := f.data.Write(fr); err != nil {
			return err
		}
		f.size += int64(len(fr))
	}
	end := w.frame('h', f, f.hsize, hintEnd, binary.LittleEndian.AppendUint64(nil, seq))
	if _, err := f.hint.Write(end); err != nil {
		return err
	}
	for _, file := range []*os.File{f.data, f.hint} {
		if err := file.Sync(); err != nil {
			return err
		}
	}
	return nil
}

func (w *mergeWriter) abort() {
	for _, f := range w.outputs {
		_ = f.data.Close()
		_ = f.hint.Close()
	}
	_ = os.RemoveAll(w.dir)
}

type relocation struct {
	key            string
	oldFile        uint32
	oldOff         int64
	newFile        uint32
	newOff         int64
	size           uint32
	seq            uint64
	expireAt       int64
	expiredDropped bool
}

// Merge compacts every immutable data file, dropping overwritten, deleted and
// expired records, and writes hint files for fast restarts. Reads and writes
// continue concurrently; only point-in-time views are excluded.
func (s *Store) Merge() (MergeStats, error) {
	s.fileGuard.Lock()
	defer s.fileGuard.Unlock()

	// Seal the active file so that everything written so far becomes input.
	s.writeMu.Lock()
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed {
		s.writeMu.Unlock()
		return MergeStats{}, ErrClosed
	}
	if s.active.size > fileHeaderSize {
		if err := s.rotate(); err != nil {
			s.writeMu.Unlock()
			return MergeStats{}, err
		}
	}
	s.mu.RLock()
	activeID := s.active.id
	var inputs []*dataFile
	for id, df := range s.files {
		if id != activeID {
			inputs = append(inputs, df)
		}
	}
	s.mu.RUnlock()
	s.writeMu.Unlock()

	sort.Slice(inputs, func(i, j int) bool { return inputs[i].id < inputs[j].id })
	stats := MergeStats{InputFiles: len(inputs)}
	if len(inputs) == 0 {
		return stats, nil
	}
	for _, df := range inputs {
		stats.BytesBefore += df.size
	}

	tmp := filepath.Join(s.opts.Dir, mergeTmpDir)
	if err := os.RemoveAll(tmp); err != nil {
		return stats, err
	}
	if err := fsutil.MkdirAll(tmp); err != nil {
		return stats, err
	}
	w := &mergeWriter{s: s, dir: tmp}
	var relocs []relocation
	var maxSeq uint64
	now := s.now()

	for _, df := range inputs {
		rd := record.NewReader(io.NewSectionReader(df.f, fileHeaderSize, df.size-fileHeaderSize), fileHeaderSize)
		for {
			off := rd.Offset()
			typ, payload, err := rd.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				w.abort()
				return stats, fmt.Errorf("%w: merge input %08x offset %d: %v", ErrCorrupt, df.id, off, err)
			}
			if df.encrypted {
				aad := recordAAD(nil, 'd', df.id, off, typ)
				if payload, err = s.opts.Sealer.Open(nil, payload, aad); err != nil {
					w.abort()
					return stats, fmt.Errorf("%w: merge input %08x offset %d: %v", ErrCorrupt, df.id, off, err)
				}
			}
			if typ == recFooter {
				continue
			}
			e, err := decodeEntry(payload)
			if err != nil {
				w.abort()
				return stats, err
			}
			if e.seq > maxSeq {
				maxSeq = e.seq
			}
			if typ != recPut {
				continue // tombstones and meta records are never carried over
			}
			s.mu.RLock()
			cur, ok := s.keydir.Get(&item{key: string(e.key)})
			live := ok && cur.fileID == df.id && cur.offset == off
			s.mu.RUnlock()
			if !live {
				continue
			}
			if e.expireAt != 0 && now >= e.expireAt {
				relocs = append(relocs, relocation{key: string(e.key), oldFile: df.id, oldOff: off, expiredDropped: true})
				stats.ExpiredKeys++
				continue
			}
			nf, noff, size, err := w.write(e)
			if err != nil {
				w.abort()
				return stats, fmt.Errorf("bitcask: merge write: %w", err)
			}
			relocs = append(relocs, relocation{
				key: string(e.key), oldFile: df.id, oldOff: off,
				newFile: nf, newOff: noff, size: size, seq: e.seq, expireAt: e.expireAt,
			})
			stats.LiveRecords++
		}
	}
	// Preserve the applied index even if every input record was dropped.
	if w.cur == nil && len(w.outputs) == 0 {
		if err := w.open(); err != nil {
			w.abort()
			return stats, err
		}
	}
	if w.cur != nil && w.cur.seq < maxSeq {
		w.cur.seq = maxSeq
	}
	if err := w.sealCurrent(); err != nil {
		w.abort()
		return stats, err
	}
	if err := fsutil.SyncDir(tmp); err != nil {
		w.abort()
		return stats, err
	}

	m := manifest{}
	for _, df := range inputs {
		m.Old = append(m.Old, df.id)
	}
	for _, f := range w.outputs {
		m.New = append(m.New, f.id)
	}
	raw, _ := json.Marshal(m)
	// Commit point.
	if err := fsutil.WriteFileAtomic(filepath.Join(s.opts.Dir, mergeMfst), raw, 0o600); err != nil {
		w.abort()
		return stats, err
	}

	s.mu.Lock()
	for _, f := range w.outputs {
		_ = f.hint.Close()
		s.files[f.id] = &dataFile{id: f.id, f: f.data, encrypted: f.enc, size: f.size}
		s.total += f.size
	}
	installed := map[uint32]int64{}
	for _, r := range relocs {
		cur, ok := s.keydir.Get(&item{key: r.key})
		still := ok && cur.fileID == r.oldFile && cur.offset == r.oldOff
		switch {
		case r.expiredDropped && still:
			s.keydir.Delete(cur)
		case r.expiredDropped:
		case still:
			// Never mutate items in place: point-in-time views may share them.
			s.keydir.ReplaceOrInsert(&item{
				key: r.key, fileID: r.newFile, offset: r.newOff, size: r.size,
				seq: r.seq, expireAt: r.expireAt,
			})
			installed[r.newFile] += int64(r.size)
		}
		// Otherwise the key was overwritten while the merge ran and the
		// copied record is already dead; it is accounted for below.
	}
	for _, f := range w.outputs {
		df := s.files[f.id]
		df.dead = f.size - fileHeaderSize - installed[f.id]
		s.dead += df.dead
	}
	for _, df := range inputs {
		_ = df.f.Close()
		delete(s.files, df.id)
		s.total -= df.size
		s.dead -= df.dead
	}
	err := installMergeOutputs(s.opts.Dir, m)
	s.mu.Unlock()
	if err != nil {
		return stats, err
	}
	if err := finishMerge(s.opts.Dir); err != nil {
		return stats, err
	}
	stats.OutputFiles = len(w.outputs)
	for _, f := range w.outputs {
		stats.BytesAfter += f.size
	}
	if stats.BytesBefore > 0 {
		stats.ReclaimedPct = 100 * float64(stats.BytesBefore-stats.BytesAfter) / float64(stats.BytesBefore)
	}
	s.opts.Logger.Info("bitcask: merge complete",
		"inputs", stats.InputFiles, "outputs", stats.OutputFiles,
		"bytes_before", stats.BytesBefore, "bytes_after", stats.BytesAfter,
		"live", stats.LiveRecords, "expired", stats.ExpiredKeys)
	return stats, nil
}

// loadHint populates the keydir from a hint file. It returns false (without
// side effects on the keydir) if the hint is missing, incomplete or damaged,
// in which case the caller scans the data file instead.
func (s *Store) loadHint(df *dataFile) bool {
	p := s.path(hintName(df.id))
	f, err := os.Open(p) // #nosec G304 -- path built from file id
	if err != nil {
		return false
	}
	defer func() { _ = f.Close() }()
	hdr := make([]byte, fileHeaderSize)
	if _, err := io.ReadFull(f, hdr); err != nil {
		return false
	}
	flags, err := decodeFileHeader(hintMagic, hdr)
	if err != nil || (flags&flagEncrypted != 0) != df.encrypted {
		return false
	}
	var hints []hint
	var endSeq uint64
	complete := false
	rd := record.NewReader(f, fileHeaderSize)
	for {
		off := rd.Offset()
		typ, payload, err := rd.Next()
		if err != nil {
			break
		}
		if df.encrypted {
			aad := recordAAD(nil, 'h', df.id, off, typ)
			if payload, err = s.opts.Sealer.Open(nil, payload, aad); err != nil {
				break
			}
		}
		if typ == hintEnd {
			if len(payload) == 8 {
				endSeq = binary.LittleEndian.Uint64(payload)
				complete = true
			}
			break
		}
		h, err := decodeHint(payload)
		if err != nil {
			break
		}
		h.key = append([]byte(nil), h.key...)
		hints = append(hints, h)
	}
	if !complete {
		s.opts.Logger.Warn("bitcask: ignoring incomplete hint file", "file", df.id)
		return false
	}
	var live int64
	for _, h := range hints {
		if h.offset < fileHeaderSize || h.offset+int64(h.size) > df.size {
			s.opts.Logger.Warn("bitcask: hint references out-of-range offset; rescanning", "file", df.id)
			return false
		}
	}
	for _, h := range hints {
		if h.seq > s.maxSeq {
			s.maxSeq = h.seq
		}
		live += int64(h.size)
		s.consider(&item{key: string(h.key), fileID: df.id, offset: h.offset, size: h.size, seq: h.seq, expireAt: h.expireAt, tomb: h.tomb})
	}
	if endSeq > s.maxSeq {
		s.maxSeq = endSeq
	}
	s.addDead(df.id, df.size-fileHeaderSize-live)
	return true
}
