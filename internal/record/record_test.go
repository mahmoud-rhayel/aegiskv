package record

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestFrameRoundTrip(t *testing.T) {
	var buf []byte
	payloads := [][]byte{[]byte("a"), {}, bytes.Repeat([]byte{7}, 100_000)}
	for i, p := range payloads {
		buf = AppendFrame(buf, byte(i+1), p)
	}
	r := NewReader(bytes.NewReader(buf), 0)
	for i, p := range payloads {
		typ, got, err := r.Next()
		if err != nil {
			t.Fatalf("frame %d: %v", i, err)
		}
		if typ != byte(i+1) || !bytes.Equal(got, p) {
			t.Fatalf("frame %d mismatch", i)
		}
	}
	if _, _, err := r.Next(); err != io.EOF {
		t.Fatalf("want EOF, got %v", err)
	}
	if r.Offset() != int64(len(buf)) {
		t.Fatalf("offset %d, want %d", r.Offset(), len(buf))
	}
}

func TestTornAndCorruptFrames(t *testing.T) {
	frame := AppendFrame(nil, 1, []byte("hello world"))
	for cut := 1; cut < len(frame); cut++ {
		r := NewReader(bytes.NewReader(frame[:cut]), 0)
		if _, _, err := r.Next(); !errors.Is(err, ErrTorn) {
			t.Fatalf("cut at %d: got %v, want ErrTorn", cut, err)
		}
	}
	bad := append([]byte(nil), frame...)
	bad[len(bad)-1] ^= 0xFF
	if _, _, err := NewReader(bytes.NewReader(bad), 0).Next(); !errors.Is(err, ErrChecksum) {
		t.Fatalf("got %v, want ErrChecksum", err)
	}
	huge := append([]byte(nil), frame...)
	huge[3] = 0xFF
	if _, _, err := NewReader(bytes.NewReader(huge), 0).Next(); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("got %v, want ErrTooLarge", err)
	}
}

func TestClassifyDamage(t *testing.T) {
	dir := t.TempDir()
	good := AppendFrame(nil, 1, []byte("first"))
	second := AppendFrame(nil, 1, []byte("second"))

	write := func(name string, data []byte) *os.File {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
		f, err := os.Open(p)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		return f
	}

	// Torn tail: valid frame followed by half a frame.
	torn := append(append([]byte(nil), good...), second[:5]...)
	if d, _ := ClassifyDamage(write("torn", torn), int64(len(good))); d != DamageTornTail {
		t.Fatalf("torn tail classified as %v", d)
	}
	// Garbage tail (out-of-order sector write): zeroes after a valid frame.
	zeros := append(append([]byte(nil), good...), make([]byte, 512)...)
	if d, _ := ClassifyDamage(write("zeros", zeros), int64(len(good))); d != DamageTornTail {
		t.Fatalf("zero tail classified as %v", d)
	}
	// Corruption: damaged first frame followed by a valid one.
	damaged := append([]byte(nil), good...)
	damaged[HeaderSize] ^= 0xFF
	corrupt := append(damaged, second...)
	if d, _ := ClassifyDamage(write("corrupt", corrupt), 0); d != DamageCorrupt {
		t.Fatalf("mid-log corruption classified as %v", d)
	}
}
