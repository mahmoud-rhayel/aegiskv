package record

import (
	"fmt"
	"io"
	"os"
)

// Damage classifies a failure found while scanning a log file.
type Damage int

const (
	// DamageNone means the file decoded cleanly to EOF.
	DamageNone Damage = iota
	// DamageTornTail means the file ends with a partially written frame (or
	// garbage that never became a valid frame). This is the expected outcome
	// of a crash during a write and is repaired by truncation.
	DamageTornTail
	// DamageCorrupt means an invalid frame is followed by valid frames. Data
	// that was previously durable has been damaged; truncating would silently
	// lose acknowledged writes, so recovery must refuse to continue.
	DamageCorrupt
)

func (d Damage) String() string {
	switch d {
	case DamageNone:
		return "none"
	case DamageTornTail:
		return "torn-tail"
	case DamageCorrupt:
		return "corrupt"
	default:
		return fmt.Sprintf("damage(%d)", int(d))
	}
}

// ClassifyDamage inspects the bytes of f from badOffset to EOF after a frame
// failed to decode at badOffset. If any checksum-valid frame starts after the
// failure point, the damage is mid-log corruption; otherwise it is a torn
// tail. The scan is bounded to maxScan bytes to keep recovery fast.
func ClassifyDamage(f *os.File, badOffset int64) (Damage, error) {
	const maxScan = 8 << 20
	st, err := f.Stat()
	if err != nil {
		return DamageCorrupt, err
	}
	remain := st.Size() - badOffset
	if remain <= 0 {
		return DamageTornTail, nil
	}
	if remain > maxScan {
		remain = maxScan
	}
	buf := make([]byte, remain)
	if _, err := f.ReadAt(buf, badOffset); err != nil && err != io.EOF {
		return DamageCorrupt, err
	}
	// Any valid frame starting strictly after the failure point means data
	// beyond the damage was durable: classify as corruption.
	for i := 1; i+HeaderSize <= len(buf); i++ {
		if ValidFrameAt(buf[i:]) {
			return DamageCorrupt, nil
		}
	}
	return DamageTornTail, nil
}
