package bitcask

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mahmoud-rhayel/aegiskv/internal/seal"
)

type clock struct{ ms atomic.Int64 }

func (c *clock) now() time.Time          { return time.UnixMilli(c.ms.Load()) }
func (c *clock) advance(d time.Duration) { c.ms.Add(d.Milliseconds()) }

func newClock() *clock {
	c := &clock{}
	c.ms.Store(1_700_000_000_000)
	return c
}

func testSealer(t testing.TB) *seal.Sealer {
	t.Helper()
	kr, err := seal.GenerateKeyring()
	if err != nil {
		t.Fatal(err)
	}
	s, err := kr.Sealer(seal.PurposeData)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func open(t testing.TB, opts Options) *Store {
	t.Helper()
	s, err := Open(opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return s
}

var seqCounter atomic.Uint64

func put(t testing.TB, s *Store, k, v string, exp int64) {
	t.Helper()
	if _, err := s.Apply([]Op{{Type: OpPut, Key: []byte(k), Value: []byte(v), ExpireAt: exp, Seq: seqCounter.Add(1)}}); err != nil {
		t.Fatal(err)
	}
}

func del(t testing.TB, s *Store, k string) bool {
	t.Helper()
	ex, err := s.Apply([]Op{{Type: OpDelete, Key: []byte(k), Seq: seqCounter.Add(1)}})
	if err != nil {
		t.Fatal(err)
	}
	return ex[0]
}

func mustGet(t testing.TB, s *Store, k string) (string, bool) {
	t.Helper()
	v, _, ok, err := s.Get([]byte(k))
	if err != nil {
		t.Fatalf("get %q: %v", k, err)
	}
	return string(v), ok
}

func TestCRUDAndReopen(t *testing.T) {
	for _, enc := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypted=%v", enc), func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{Dir: dir}
			if enc {
				opts.Sealer = testSealer(t)
			}
			s := open(t, opts)
			put(t, s, "alpha", "1", 0)
			put(t, s, "beta", "2", 0)
			put(t, s, "alpha", "1b", 0)
			if !del(t, s, "beta") {
				t.Fatal("delete of existing key reported missing")
			}
			if del(t, s, "nope") {
				t.Fatal("delete of missing key reported existing")
			}
			if v, ok := mustGet(t, s, "alpha"); !ok || v != "1b" {
				t.Fatalf("alpha = %q,%v", v, ok)
			}
			if _, ok := mustGet(t, s, "beta"); ok {
				t.Fatal("deleted key still visible")
			}
			seq := s.AppliedSeq()
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s = open(t, opts)
			defer s.Close()
			if v, ok := mustGet(t, s, "alpha"); !ok || v != "1b" {
				t.Fatalf("after reopen alpha = %q,%v", v, ok)
			}
			if _, ok := mustGet(t, s, "beta"); ok {
				t.Fatal("deleted key resurrected after reopen")
			}
			if s.AppliedSeq() != seq {
				t.Fatalf("applied seq %d, want %d", s.AppliedSeq(), seq)
			}
			if enc {
				files, _ := filepath.Glob(filepath.Join(dir, "*.data"))
				for _, f := range files {
					raw, _ := os.ReadFile(f)
					if bytes.Contains(raw, []byte("alpha")) {
						t.Fatal("plaintext key found in encrypted data file")
					}
				}
			}
		})
	}
}

func TestValidation(t *testing.T) {
	s := open(t, Options{Dir: t.TempDir()})
	defer s.Close()
	if _, err := s.Apply([]Op{{Type: OpPut, Key: nil, Seq: 1}}); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("empty key: %v", err)
	}
	if _, err := s.Apply([]Op{{Type: OpPut, Key: make([]byte, MaxKeySize+1), Seq: 1}}); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("huge key: %v", err)
	}
	if _, err := s.Apply([]Op{{Type: OpPut, Key: []byte("k"), Value: make([]byte, MaxValueSize+1), Seq: 1}}); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("huge value: %v", err)
	}
}

func TestTTL(t *testing.T) {
	c := newClock()
	dir := t.TempDir()
	s := open(t, Options{Dir: dir, Now: c.now})
	exp := c.now().Add(5 * time.Second).UnixMilli()
	put(t, s, "session", "token", exp)
	put(t, s, "forever", "x", 0)
	if _, ok := mustGet(t, s, "session"); !ok {
		t.Fatal("key expired early")
	}
	c.advance(5 * time.Second)
	if _, ok := mustGet(t, s, "session"); ok {
		t.Fatal("key visible after expiry")
	}
	items, _, _ := s.Scan(nil, nil, 10, true)
	if len(items) != 1 || string(items[0].Key) != "forever" {
		t.Fatalf("scan returned expired key: %v", items)
	}
	if del(t, s, "session") {
		t.Fatal("delete of expired key reported existing")
	}
	put(t, s, "session2", "t", c.now().Add(time.Second).UnixMilli())
	c.advance(2 * time.Second)
	st, err := s.Merge()
	if err != nil {
		t.Fatal(err)
	}
	if st.ExpiredKeys != 1 {
		t.Fatalf("merge dropped %d expired keys, want 1", st.ExpiredKeys)
	}
	if s.Len() != 1 {
		t.Fatalf("keydir has %d keys after merge, want 1", s.Len())
	}
	_ = s.Close()
}

func TestScanPrefixPagination(t *testing.T) {
	s := open(t, Options{Dir: t.TempDir()})
	defer s.Close()
	for i := 0; i < 25; i++ {
		put(t, s, fmt.Sprintf("user/%02d", i), "v", 0)
	}
	put(t, s, "users", "x", 0)
	put(t, s, "admin", "x", 0)
	var all []string
	var after []byte
	for {
		page, more, err := s.Scan([]byte("user/"), after, 10, false)
		if err != nil {
			t.Fatal(err)
		}
		for _, kv := range page {
			all = append(all, string(kv.Key))
			if string(kv.Value) != "v" {
				t.Fatal("bad value")
			}
		}
		if !more {
			break
		}
		after = page[len(page)-1].Key
	}
	if len(all) != 25 || all[0] != "user/00" || all[24] != "user/24" {
		t.Fatalf("pagination returned %d keys: %v", len(all), all)
	}
}

// TestCrashTornTail simulates a crash in the middle of an append: the process
// dies without Close and the last frame is only partially on disk.
func TestCrashTornTail(t *testing.T) {
	for _, enc := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypted=%v", enc), func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{Dir: dir}
			if enc {
				opts.Sealer = testSealer(t)
			}
			s := open(t, opts)
			for i := 0; i < 50; i++ {
				put(t, s, fmt.Sprintf("k%03d", i), fmt.Sprintf("v%03d", i), 0)
			}
			seq := s.AppliedSeq()
			// Crash: no Close. Then a torn partial record lands at the tail.
			active := filepath.Join(dir, dataName(s.active.id))
			s.closeFiles()
			f, err := os.OpenFile(active, os.O_WRONLY|os.O_APPEND, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = f.Write([]byte{0xFF, 0x00, 0x00, 0x00, 0xAB, 0xCD})
			_ = f.Close()

			s2 := open(t, opts)
			for i := 0; i < 50; i++ {
				if v, ok := mustGet(t, s2, fmt.Sprintf("k%03d", i)); !ok || v != fmt.Sprintf("v%03d", i) {
					t.Fatalf("key %d lost after crash recovery", i)
				}
			}
			if s2.AppliedSeq() != seq {
				t.Fatalf("applied %d, want %d", s2.AppliedSeq(), seq)
			}
			// The repaired file is now sealed: reopen must be clean.
			_ = s2.Close()
			s3 := open(t, opts)
			_ = s3.Close()
		})
	}
}

func TestCorruptionInSealedFileIsDetected(t *testing.T) {
	dir := t.TempDir()
	s := open(t, Options{Dir: dir})
	for i := 0; i < 20; i++ {
		put(t, s, fmt.Sprintf("k%02d", i), "value", 0)
	}
	_ = s.Close()
	files, _ := filepath.Glob(filepath.Join(dir, "*.data"))
	raw, _ := os.ReadFile(files[0])
	raw[fileHeaderSize+15] ^= 0x40 // flip a bit inside the first record
	_ = os.WriteFile(files[0], raw, 0o600)
	if _, err := Open(Options{Dir: dir}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("got %v, want ErrCorrupt", err)
	}
}

func TestWrongKeyAndMissingKey(t *testing.T) {
	dir := t.TempDir()
	s := open(t, Options{Dir: dir, Sealer: testSealer(t)})
	put(t, s, "k", "v", 0)
	_ = s.Close()
	if _, err := Open(Options{Dir: dir}); !errors.Is(err, ErrKeyRequired) {
		t.Fatalf("no key: %v", err)
	}
	if _, err := Open(Options{Dir: dir, Sealer: testSealer(t)}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("wrong key: %v", err)
	}
}

func TestMergeReclaimsSpaceAndUsesHints(t *testing.T) {
	for _, enc := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypted=%v", enc), func(t *testing.T) {
			dir := t.TempDir()
			opts := Options{Dir: dir, MaxFileSize: 4 << 10}
			if enc {
				opts.Sealer = testSealer(t)
			}
			s := open(t, opts)
			want := map[string]string{}
			for round := 0; round < 20; round++ {
				for i := 0; i < 30; i++ {
					k := fmt.Sprintf("key-%02d", i)
					v := fmt.Sprintf("round-%02d-%s", round, bytes.Repeat([]byte("x"), 40))
					put(t, s, k, v, 0)
					want[k] = v
				}
			}
			for i := 0; i < 10; i++ {
				k := fmt.Sprintf("key-%02d", i)
				del(t, s, k)
				delete(want, k)
			}
			seq := s.AppliedSeq()
			before := s.Stats()
			st, err := s.Merge()
			if err != nil {
				t.Fatal(err)
			}
			after := s.Stats()
			if after.TotalBytes >= before.TotalBytes/2 {
				t.Fatalf("merge did not reclaim space: %d -> %d", before.TotalBytes, after.TotalBytes)
			}
			if st.LiveRecords != len(want) {
				t.Fatalf("merged %d live records, want %d", st.LiveRecords, len(want))
			}
			check := func(s *Store) {
				for k, v := range want {
					if got, ok := mustGet(t, s, k); !ok || got != v {
						t.Fatalf("%s = %q,%v want %q", k, got, ok, v)
					}
				}
				for i := 0; i < 10; i++ {
					if _, ok := mustGet(t, s, fmt.Sprintf("key-%02d", i)); ok {
						t.Fatal("deleted key resurrected by merge")
					}
				}
				if s.AppliedSeq() != seq {
					t.Fatalf("applied seq %d, want %d", s.AppliedSeq(), seq)
				}
			}
			check(s)
			_ = s.Close()
			hints, _ := filepath.Glob(filepath.Join(dir, "*.hint"))
			if len(hints) == 0 {
				t.Fatal("merge wrote no hint files")
			}
			s = open(t, opts)
			check(s)
			_ = s.Close()
			// Damaged hints must fall back to scanning the data file.
			for _, h := range hints {
				_ = os.WriteFile(h, []byte("garbage"), 0o600)
			}
			s = open(t, opts)
			check(s)
			_ = s.Close()
		})
	}
}

func TestMergeCrashRecovery(t *testing.T) {
	dir := t.TempDir()
	s := open(t, Options{Dir: dir})
	for i := 0; i < 10; i++ {
		put(t, s, fmt.Sprintf("k%d", i), "v1", 0)
		put(t, s, fmt.Sprintf("k%d", i), "v2", 0)
	}
	_ = s.Close()

	// Case 1: crash before the commit point leaves a partial merge.tmp.
	_ = os.MkdirAll(filepath.Join(dir, mergeTmpDir), 0o700)
	_ = os.WriteFile(filepath.Join(dir, mergeTmpDir, dataName(999)), []byte("partial"), 0o600)
	s = open(t, Options{Dir: dir})
	if _, err := os.Stat(filepath.Join(dir, mergeTmpDir)); !os.IsNotExist(err) {
		t.Fatal("incomplete merge output not discarded")
	}
	if v, ok := mustGet(t, s, "k3"); !ok || v != "v2" {
		t.Fatal("data lost after discarding partial merge")
	}
	_, err := s.Merge()
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	// Case 2: crash right after the commit point (manifest written, outputs
	// still in merge.tmp, inputs still present). Recreate that state.
	src := t.TempDir()
	s = open(t, Options{Dir: src})
	for i := 0; i < 10; i++ {
		put(t, s, fmt.Sprintf("k%d", i), "old", 0)
		put(t, s, fmt.Sprintf("k%d", i), "new", 0)
	}
	_ = s.Close()
	inputs, _ := listIDs(src, dataSuffix)
	snapshotDir := t.TempDir()
	copyDir(t, src, snapshotDir) // pre-merge state
	s = open(t, Options{Dir: src})
	if _, err := s.Merge(); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	outputs, _ := listIDs(src, dataSuffix)
	// Build the crash state: inputs present + outputs in merge.tmp + manifest.
	crash := t.TempDir()
	copyDir(t, snapshotDir, crash)
	_ = os.MkdirAll(filepath.Join(crash, mergeTmpDir), 0o700)
	var newIDs []uint32
	for _, id := range outputs {
		newIDs = append(newIDs, id)
		for _, n := range []string{dataName(id), hintName(id)} {
			if raw, err := os.ReadFile(filepath.Join(src, n)); err == nil {
				_ = os.WriteFile(filepath.Join(crash, mergeTmpDir, n), raw, 0o600)
			}
		}
	}
	mf := fmt.Sprintf(`{"old":%s,"new":%s}`, idsJSON(inputs), idsJSON(newIDs))
	_ = os.WriteFile(filepath.Join(crash, mergeMfst), []byte(mf), 0o600)
	s = open(t, Options{Dir: crash})
	defer s.Close()
	for i := 0; i < 10; i++ {
		if v, ok := mustGet(t, s, fmt.Sprintf("k%d", i)); !ok || v != "new" {
			t.Fatalf("k%d = %q,%v after roll-forward", i, v, ok)
		}
	}
	if _, err := os.Stat(filepath.Join(crash, mergeMfst)); !os.IsNotExist(err) {
		t.Fatal("manifest not removed after roll-forward")
	}
}

func idsJSON(ids []uint32) string {
	out := "["
	for i, id := range ids {
		if i > 0 {
			out += ","
		}
		out += fmt.Sprint(id)
	}
	return out + "]"
}

func copyDir(t *testing.T, src, dst string) {
	t.Helper()
	ents, _ := os.ReadDir(src)
	for _, e := range ents {
		if e.IsDir() {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(src, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		_ = os.WriteFile(filepath.Join(dst, e.Name()), raw, 0o600)
	}
}

func TestViewIsPointInTime(t *testing.T) {
	s := open(t, Options{Dir: t.TempDir(), MaxFileSize: 1 << 10})
	defer s.Close()
	for i := 0; i < 50; i++ {
		put(t, s, fmt.Sprintf("k%02d", i), "before", 0)
	}
	v, err := s.View()
	if err != nil {
		t.Fatal(err)
	}
	seq := v.Seq()
	for i := 0; i < 50; i++ {
		put(t, s, fmt.Sprintf("k%02d", i), "after", 0)
	}
	del(t, s, "k00")
	count := 0
	err = v.ForEach(time.Now().UnixMilli(), func(k, val []byte, _ int64) error {
		if string(val) != "before" {
			return fmt.Errorf("view observed later write for %s", k)
		}
		count++
		return nil
	})
	v.Close()
	if err != nil {
		t.Fatal(err)
	}
	if count != 50 || seq == s.AppliedSeq() {
		t.Fatalf("view saw %d keys", count)
	}
}

func TestRestore(t *testing.T) {
	src := open(t, Options{Dir: t.TempDir()})
	for i := 0; i < 100; i++ {
		put(t, src, fmt.Sprintf("k%03d", i), fmt.Sprintf("v%d", i), 0)
	}
	v, _ := src.View()
	dst := filepath.Join(t.TempDir(), "restored")
	err := Restore(Options{Dir: dst}, 4242, func(putFn func(k, val []byte, exp int64) error) error {
		return v.ForEach(time.Now().UnixMilli(), putFn)
	})
	v.Close()
	_ = src.Close()
	if err != nil {
		t.Fatal(err)
	}
	s := open(t, Options{Dir: dst})
	defer s.Close()
	if s.Len() != 100 || s.AppliedSeq() != 4242 {
		t.Fatalf("restored %d keys at seq %d", s.Len(), s.AppliedSeq())
	}
	if v, ok := mustGet(t, s, "k042"); !ok || v != "v42" {
		t.Fatal("restored value mismatch")
	}
}

func TestMarkAppliedPersists(t *testing.T) {
	dir := t.TempDir()
	s := open(t, Options{Dir: dir})
	if err := s.MarkApplied(77); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	s = open(t, Options{Dir: dir})
	defer s.Close()
	if s.AppliedSeq() != 77 {
		t.Fatalf("applied %d, want 77", s.AppliedSeq())
	}
}

// TestConcurrentStress runs writers, readers, scanners, views and merges
// concurrently under the race detector and verifies final state.
func TestConcurrentStress(t *testing.T) {
	s := open(t, Options{Dir: t.TempDir(), MaxFileSize: 8 << 10, MergeMinDeadBytes: 1, MergeDeadRatio: 0.1})
	defer s.Close()
	const keys = 64
	var wg sync.WaitGroup
	stop := make(chan struct{})
	var seq atomic.Uint64
	final := make([]atomic.Value, keys)

	var writeMu sync.Mutex // Raft applies serially; model that here
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(w)))
			for i := 0; i < 400; i++ {
				k := r.Intn(keys)
				v := fmt.Sprintf("w%d-%d", w, i)
				writeMu.Lock()
				_, err := s.Apply([]Op{{Type: OpPut, Key: []byte(fmt.Sprintf("k%02d", k)), Value: []byte(v), Seq: seq.Add(1)}})
				final[k].Store(v)
				writeMu.Unlock()
				if err != nil {
					t.Error(err)
					return
				}
			}
		}(w)
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, _, _, err := s.Get([]byte("k07")); err != nil {
					t.Error(err)
					return
				}
				if _, _, err := s.Scan([]byte("k"), nil, 16, false); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if s.NeedsMerge() {
				if _, err := s.Merge(); err != nil {
					t.Error(err)
					return
				}
			}
			if v, err := s.View(); err == nil {
				_ = v.ForEach(time.Now().UnixMilli(), func(_, _ []byte, _ int64) error { return nil })
				v.Close()
			}
			time.Sleep(time.Millisecond)
		}
	}()
	time.Sleep(10 * time.Millisecond)
	// Wait for writers (first 4 goroutines) by polling the sequence.
	deadline := time.Now().Add(30 * time.Second)
	for seq.Load() < 1600 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	for k := 0; k < keys; k++ {
		want, _ := final[k].Load().(string)
		got, ok := mustGet(t, s, fmt.Sprintf("k%02d", k))
		if want == "" {
			continue
		}
		if !ok || got != want {
			t.Fatalf("k%02d = %q want %q", k, got, want)
		}
	}
}

func BenchmarkApply(b *testing.B) {
	for _, enc := range []bool{false, true} {
		b.Run(fmt.Sprintf("encrypted=%v", enc), func(b *testing.B) {
			opts := Options{Dir: b.TempDir()}
			if enc {
				opts.Sealer = testSealer(b)
			}
			s := open(b, opts)
			defer s.Close()
			val := bytes.Repeat([]byte("v"), 128)
			b.SetBytes(128)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, err := s.Apply([]Op{{Type: OpPut, Key: []byte(fmt.Sprintf("key-%d", i%100000)), Value: val, Seq: uint64(i + 1)}})
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkGet(b *testing.B) {
	s := open(b, Options{Dir: b.TempDir()})
	defer s.Close()
	val := bytes.Repeat([]byte("v"), 128)
	for i := 0; i < 10000; i++ {
		_, _ = s.Apply([]Op{{Type: OpPut, Key: []byte(fmt.Sprintf("key-%d", i)), Value: val, Seq: uint64(i + 1)}})
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if _, _, _, err := s.Get([]byte(fmt.Sprintf("key-%d", i%10000))); err != nil {
				b.Fatal(err)
			}
			i++
		}
	})
}

// TryView must not wait for a merge: the Raft loop calls it.
func TestTryViewDoesNotWaitForMerge(t *testing.T) {
	s, err := Open(Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	s.fileGuard.Lock() // what a running merge holds
	done := make(chan error, 1)
	go func() {
		_, err := s.TryView()
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrBusy) {
			t.Fatalf("TryView during merge = %v, want ErrBusy", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("TryView blocked behind the merge")
	}
	s.fileGuard.Unlock()
	v, err := s.TryView()
	if err != nil {
		t.Fatalf("TryView after merge: %v", err)
	}
	v.Close()
}
