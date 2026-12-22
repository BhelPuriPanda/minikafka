package protocol

import (
	"encoding/binary"
	"errors"
)

var ErrShortBuffer = errors.New("protocol: buffer too short")

// ---- encoding helpers ----

// putStr appends [len u16][bytes].
func putStr(b []byte, s string) []byte {
	b = binary.BigEndian.AppendUint16(b, uint16(len(s)))
	return append(b, s...)
}

// putBytes appends [len u32][bytes].
func putBytes(b []byte, p []byte) []byte {
	b = binary.BigEndian.AppendUint32(b, uint32(len(p)))
	return append(b, p...)
}

// ---- decoding helper ----

// dec reads values off the front of b. The first time something goes wrong
// (not enough bytes) it records err, and every later call does nothing.
// So you can read many fields and check d.err ONCE at the end.
type dec struct {
	b   []byte
	err error
}

// take removes and returns the next n bytes.
func (d *dec) take(n int) []byte {
	if d.err != nil {
		return nil
	}
	if n < 0 || len(d.b) < n {
		d.err = ErrShortBuffer
		return nil
	}
	p := d.b[:n]
	d.b = d.b[n:]
	return p
}

func (d *dec) u16() uint16 {
	p := d.take(2)
	if p == nil {
		return 0
	}
	return binary.BigEndian.Uint16(p)
}

func (d *dec) u32() uint32 {
	p := d.take(4)
	if p == nil {
		return 0
	}
	return binary.BigEndian.Uint32(p)
}

func (d *dec) u64() uint64 {
	p := d.take(8)
	if p == nil {
		return 0
	}
	return binary.BigEndian.Uint64(p)
}

func (d *dec) i32() int32 { return int32(d.u32()) }

func (d *dec) i64() int64 { return int64(d.u64()) }

// str reads [len u16][bytes].
func (d *dec) str() string { return string(d.take(int(d.u16()))) }

// bytes reads [len u32][bytes] and returns a copy.
func (d *dec) bytes() []byte {
	n := d.u32()
	if d.err == nil && uint64(n) > uint64(len(d.b)) {
		d.err = ErrShortBuffer
		return nil
	}
	p := d.take(int(n))
	out := make([]byte, len(p))
	copy(out, p)
	return out
}
