package raft

import "testing"

func TestRangeEntriesClipsToMemory(t *testing.T) {
	ms := NewMemoryStorage([]uint64{1})
	var ents []Entry
	for i := uint64(1); i <= 20; i++ {
		ents = append(ents, Entry{Index: i, Term: 1 + i/10})
	}
	if err := ms.Append(ents); err != nil {
		t.Fatal(err)
	}
	if err := ms.Compact(5); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		lo, hi      uint64
		first, last uint64
		n           int
	}{
		{0, 3, 0, 0, 0},     // entirely compacted
		{0, 8, 6, 8, 3},     // clipped at the compaction point
		{10, 12, 10, 12, 3}, // inside
		{18, 99, 18, 20, 3}, // clipped at the last index
		{21, 30, 0, 0, 0},   // beyond the log
		{12, 11, 0, 0, 0},   // empty range
	}
	for _, c := range cases {
		got := ms.RangeEntries(c.lo, c.hi)
		if len(got) != c.n {
			t.Fatalf("RangeEntries(%d,%d) returned %d entries, want %d", c.lo, c.hi, len(got), c.n)
		}
		if c.n == 0 {
			continue
		}
		if got[0].Index != c.first || got[len(got)-1].Index != c.last {
			t.Fatalf("RangeEntries(%d,%d) = [%d..%d], want [%d..%d]", c.lo, c.hi, got[0].Index, got[len(got)-1].Index, c.first, c.last)
		}
		for i, e := range got {
			if e.Index != c.first+uint64(i) || e.Term != 1+e.Index/10 {
				t.Fatalf("entry %d = %+v", i, e)
			}
		}
	}
}
