package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
	"testing/iotest"
)

func roundTrip(t *testing.T, in Frame) Frame {
	t.Helper()
	var buf bytes.Buffer
	if err := WriteFrame(&buf, in); err != nil {
		t.Fatalf("WriteFrame: %v", err)
	}
	out, err := ReadFrame(&buf)
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	return out
}

func TestRoundTrip(t *testing.T) {
	in := Frame{API: 1, CorrID: 42, Payload: []byte("hello")}
	out := roundTrip(t, in)
	if out.API != 1 || out.CorrID != 42 || string(out.Payload) != "hello" {
		t.Fatalf("got %+v", out)
	}
}

func TestEmptyPayload(t *testing.T) {
	out := roundTrip(t, Frame{API: 2, CorrID: 7})
	if out.API != 2 || out.CorrID != 7 || len(out.Payload) != 0 {
		t.Fatalf("got %+v", out)
	}
}

// Pins the exact bytes. Use this to check your byte order and the meaning of len.
func TestGoldenBytes(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, Frame{API: 0x02, CorrID: 0x01020304, Payload: []byte{0xAA, 0xBB}}); err != nil {
		t.Fatal(err)
	}
	want := []byte{
		0x00, 0x00, 0x00, 0x07, // len = 1 (api) + 4 (corrID) + 2 (payload)
		0x02,                   // api
		0x01, 0x02, 0x03, 0x04, // corrID, big-endian
		0xAA, 0xBB, // payload
	}
	if !bytes.Equal(buf.Bytes(), want) {
		t.Fatalf("wire bytes\n got % x\nwant % x", buf.Bytes(), want)
	}
}

// TCP can hand you data in tiny pieces. ReadFrame must cope.
func TestPartialReads(t *testing.T) {
	var buf bytes.Buffer
	payload := bytes.Repeat([]byte{0xAB}, 1000)
	_ = WriteFrame(&buf, Frame{API: 2, CorrID: 9, Payload: payload})
	out, err := ReadFrame(iotest.OneByteReader(&buf))
	if err != nil {
		t.Fatal(err)
	}
	if out.CorrID != 9 || !bytes.Equal(out.Payload, payload) {
		t.Fatal("payload mismatch after one-byte reads")
	}
}

func TestBackToBack(t *testing.T) {
	var buf bytes.Buffer
	for i := uint32(0); i < 3; i++ {
		_ = WriteFrame(&buf, Frame{API: 1, CorrID: i, Payload: []byte{byte(i)}})
	}
	r := iotest.OneByteReader(&buf)
	for i := uint32(0); i < 3; i++ {
		f, err := ReadFrame(r)
		if err != nil || f.CorrID != i || f.Payload[0] != byte(i) {
			t.Fatalf("frame %d: %+v err=%v", i, f, err)
		}
	}
}

// Clean close between frames is io.EOF. Close in the middle is io.ErrUnexpectedEOF.
func TestEOFVariants(t *testing.T) {
	if _, err := ReadFrame(bytes.NewReader(nil)); err != io.EOF {
		t.Fatalf("empty stream: want io.EOF, got %v", err)
	}
	var buf bytes.Buffer
	_ = WriteFrame(&buf, Frame{API: 1, CorrID: 1, Payload: []byte("abcdef")})
	full := buf.Bytes()
	for _, cut := range []int{2, 4, 6, len(full) - 1} { // mid-len, after len, mid-header, mid-payload
		if _, err := ReadFrame(bytes.NewReader(full[:cut])); err != io.ErrUnexpectedEOF {
			t.Fatalf("cut at %d: want io.ErrUnexpectedEOF, got %v", cut, err)
		}
	}
}

func TestRejectsBadLength(t *testing.T) {
	hdr := func(n uint32) []byte {
		b := make([]byte, 4)
		binary.BigEndian.PutUint32(b, n)
		return b
	}
	// Only 4 bytes follow, so a correct impl must reject WITHOUT trying to read or allocate 'n' bytes.
	if _, err := ReadFrame(bytes.NewReader(hdr(MaxFrameSize + 1))); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("too large: got %v", err)
	}
	if _, err := ReadFrame(bytes.NewReader(hdr(0xFFFFFFFF))); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("0xFFFFFFFF: got %v", err)
	}
	for _, n := range []uint32{0, 4} {
		if _, err := ReadFrame(bytes.NewReader(hdr(n))); !errors.Is(err, ErrFrameTooSmall) {
			t.Fatalf("len=%d: got %v", n, err)
		}
	}
}

func TestWriteRejectsOversize(t *testing.T) {
	err := WriteFrame(io.Discard, Frame{API: 1, Payload: make([]byte, MaxFrameSize)}) // 5 header bytes push it over
	if !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("got %v", err)
	}
}

type countingWriter struct{ calls int }

func (c *countingWriter) Write(p []byte) (int, error) { c.calls++; return len(p), nil }

// Two goroutines sharing a conn would interleave bytes if a frame took several Writes.
func TestSingleWriteCall(t *testing.T) {
	var cw countingWriter
	if err := WriteFrame(&cw, Frame{API: 1, CorrID: 1, Payload: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	if cw.calls != 1 {
		t.Fatalf("WriteFrame made %d Write calls, want 1", cw.calls)
	}
}

// The payload must not alias a reused buffer: later reads can't corrupt earlier frames.
func TestPayloadIndependence(t *testing.T) {
	var buf bytes.Buffer
	_ = WriteFrame(&buf, Frame{API: 1, CorrID: 1, Payload: []byte("first")})
	_ = WriteFrame(&buf, Frame{API: 1, CorrID: 2, Payload: []byte("other")})
	a, _ := ReadFrame(&buf)
	_, _ = ReadFrame(&buf)
	if string(a.Payload) != "first" {
		t.Fatalf("first payload was overwritten: %q", a.Payload)
	}
}
