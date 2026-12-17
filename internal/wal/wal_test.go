package wal

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/mahmoud-rhayel/aegiskv/internal/seal"
)

func collect(t *testing.T, opts Options) (*WAL, []Record) {
	t.Helper()
	var got []Record
	w, err := Open(opts, func(_ uint64, r Record) error {
		got = append(got, Record{Type: r.Type, Data: append([]byte(nil), r.Data...)})
		return nil
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return w, got
}

func rec(i int) Record {
	return Record{Type: byte(1 + i%3), Data: []byte(fmt.Sprintf("record-%04d", i))}
}

func sealer(t *testing.T) *seal.Sealer {
	t.Helper()
	kr, err := seal.GenerateKeyring()
	if err != nil {
		t.Fatal(err)
	}
	s, err := kr.Sealer(seal.PurposeWAL)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestAppendReopen(t *testing.T) {
	for _, enc := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypted=%v", enc), func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{Dir: dir, SegmentSize: 512}
			if enc {
				opts.Sealer = sealer(t)
			}
			w, got := collect(t, opts)
			if len(got) != 0 {
				t.Fatal("fresh WAL replayed records")
			}
			for i := 0; i < 100; i++ {
				if err := w.Append(rec(i)); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			segs, _ := ListSegments(dir)
			if len(segs) < 3 {
				t.Fatalf("expected rotation into several segments, got %d", len(segs))
			}
			w2, got := collect(t, opts)
			defer w2.Close()
			if len(got) != 100 {
				t.Fatalf("replayed %d records, want 100", len(got))
			}
			for i, r := range got {
				if r.Type != rec(i).Type || !bytes.Equal(r.Data, rec(i).Data) {
					t.Fatalf("record %d mismatch", i)
				}
			}
			if enc {
				for _, s := range segs {
					raw, _ := os.ReadFile(filepath.Join(dir, SegmentName(s)))
					if bytes.Contains(raw, []byte("record-")) {
						t.Fatal("plaintext found in encrypted segment")
					}
				}
			}
		})
	}
}

func TestTornTailIsTruncated(t *testing.T) {
	dir := t.TempDir()
	w, _ := collect(t, Options{Dir: dir})
	for i := 0; i < 10; i++ {
		_ = w.Append(rec(i))
	}
	_ = w.Close()
	segs, _ := ListSegments(dir)
	p := filepath.Join(dir, SegmentName(segs[len(segs)-1]))
	st, _ := os.Stat(p)
	// Simulate a crash mid-write: a partial frame at the end.
	f, _ := os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0o600)
	_, _ = f.Write([]byte{0x20, 0, 0, 0, 1, 2, 3})
	_ = f.Close()

	w2, got := collect(t, Options{Dir: dir})
	if len(got) != 10 {
		t.Fatalf("replayed %d, want 10", len(got))
	}
	st2, _ := os.Stat(p)
	if st2.Size() != st.Size() {
		t.Fatalf("torn tail not truncated: size %d want %d", st2.Size(), st.Size())
	}
	// The WAL remains writable after repair.
	if err := w2.Append(rec(10)); err != nil {
		t.Fatal(err)
	}
	_ = w2.Close()
	_, got = collect(t, Options{Dir: dir})
	if len(got) != 11 {
		t.Fatalf("after repair+append replayed %d, want 11", len(got))
	}
}

func TestMidLogCorruptionIsFatal(t *testing.T) {
	dir := t.TempDir()
	w, _ := collect(t, Options{Dir: dir})
	for i := 0; i < 10; i++ {
		_ = w.Append(rec(i))
	}
	_ = w.Close()
	segs, _ := ListSegments(dir)
	p := filepath.Join(dir, SegmentName(segs[0]))
	raw, _ := os.ReadFile(p)
	raw[headerSize+12] ^= 0xFF // inside the first record's payload
	_ = os.WriteFile(p, raw, 0o600)

	_, err := Open(Options{Dir: dir}, func(uint64, Record) error { return nil })
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("got %v, want ErrCorrupt", err)
	}
}

func TestEncryptedTamperAndMissingKey(t *testing.T) {
	dir := t.TempDir()
	s := sealer(t)
	w, _ := collect(t, Options{Dir: dir, Sealer: s})
	_ = w.Append(rec(0), rec(1))
	_ = w.Close()

	if _, err := Open(Options{Dir: dir}, func(uint64, Record) error { return nil }); !errors.Is(err, ErrKeyRequired) {
		t.Fatalf("open without key: got %v, want ErrKeyRequired", err)
	}
	if _, err := Open(Options{Dir: dir, Sealer: sealer(t)}, func(uint64, Record) error { return nil }); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("open with wrong key: got %v, want ErrCorrupt", err)
	}
}

func TestRecordSwapDetectedByAAD(t *testing.T) {
	dir := t.TempDir()
	s := sealer(t)
	w, _ := collect(t, Options{Dir: dir, Sealer: s})
	a := Record{Type: 1, Data: []byte("AAAAAAAA")}
	b := Record{Type: 1, Data: []byte("BBBBBBBB")}
	_ = w.Append(a, b)
	_ = w.Close()
	segs, _ := ListSegments(dir)
	p := filepath.Join(dir, SegmentName(segs[0]))
	raw, _ := os.ReadFile(p)
	body := raw[headerSize:]
	half := len(body) / 2
	// Both frames have identical length; swapping them keeps CRCs valid but
	// must fail authentication because the AAD binds each to its offset.
	swapped := append(append(append([]byte(nil), raw[:headerSize]...), body[half:]...), body[:half]...)
	_ = os.WriteFile(p, swapped, 0o600)
	if _, err := Open(Options{Dir: dir, Sealer: s}, func(uint64, Record) error { return nil }); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("swapped records accepted: %v", err)
	}
}

func TestMigratePlaintextToEncrypted(t *testing.T) {
	dir := t.TempDir()
	w, _ := collect(t, Options{Dir: dir})
	_ = w.Append(rec(0))
	_ = w.Close()
	s := sealer(t)
	w2, got := collect(t, Options{Dir: dir, Sealer: s})
	if len(got) != 1 {
		t.Fatalf("got %d records", len(got))
	}
	_ = w2.Append(rec(1))
	_ = w2.Close()
	_, got = collect(t, Options{Dir: dir, Sealer: s})
	if len(got) != 2 {
		t.Fatalf("after migration got %d records, want 2", len(got))
	}
}

func TestRemoveSegmentsAndOnRotate(t *testing.T) {
	dir := t.TempDir()
	hdr := Record{Type: 9, Data: []byte("segment-header")}
	opts := Options{Dir: dir, SegmentSize: 256, OnRotate: func() []Record { return []Record{hdr} }}
	w, _ := collect(t, opts)
	for i := 0; i < 50; i++ {
		_ = w.Append(rec(i))
	}
	active := w.ActiveSegment()
	n, err := w.RemoveSegmentsBefore(active)
	if err != nil || n == 0 {
		t.Fatalf("remove: n=%d err=%v", n, err)
	}
	_ = w.Close()
	_, got := collect(t, opts)
	if len(got) == 0 || got[0].Type != 9 {
		t.Fatal("surviving segment does not begin with the rotation header")
	}
}

func TestTornHeaderSegmentDiscarded(t *testing.T) {
	dir := t.TempDir()
	w, _ := collect(t, Options{Dir: dir})
	_ = w.Append(rec(0))
	_ = w.Close()
	// A crash right after creating the next segment file.
	_ = os.WriteFile(filepath.Join(dir, SegmentName(2)), []byte("AEGI"), 0o600)
	w2, got := collect(t, Options{Dir: dir})
	defer w2.Close()
	if len(got) != 1 {
		t.Fatalf("got %d records, want 1", len(got))
	}
}

func BenchmarkAppendSync(b *testing.B) {
	for _, enc := range []bool{false, true} {
		b.Run(fmt.Sprintf("encrypted=%v", enc), func(b *testing.B) {
			opts := Options{Dir: b.TempDir()}
			if enc {
				kr, _ := seal.GenerateKeyring()
				opts.Sealer, _ = kr.Sealer(seal.PurposeWAL)
			}
			w, err := Open(opts, func(uint64, Record) error { return nil })
			if err != nil {
				b.Fatal(err)
			}
			defer w.Close()
			payload := bytes.Repeat([]byte("x"), 256)
			b.SetBytes(int64(len(payload)) * 64)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for j := 0; j < 64; j++ { // group commit of 64 records per fsync
					_ = w.Append(Record{Type: 1, Data: payload})
				}
				if err := w.Sync(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
