package protocol

import (
	"encoding/binary"
	"errors"
	"io"
)

type Frame struct {
	API     uint8
	CorrID  uint32
	Payload []byte
}

const MaxFrameSize = 16 << 20 // 16 MiB

var (
	ErrFrameTooLarge = errors.New("protocol: frame too large")
	ErrFrameTooSmall = errors.New("protocol: frame shorter than header")
)

func WriteFrame(w io.Writer, f Frame) error {
	// BLANK 1: n = bytes AFTER the len field = api(1) + corrID(4) + payload
	n := 1 + 4 + len(f.Payload)

	if n > MaxFrameSize {
		return ErrFrameTooLarge
	}

	// BLANK 2: one buffer holding the len field (4 bytes) plus n bytes
	buf := make([]byte, 4+n)

	// BLANK 3: put n into buf[0:4], big-endian. Use binary.BigEndian.____(buf[0:4], uint32(n))
	binary.BigEndian.PutUint32(buf[0:4], uint32(n))

	// BLANK 4: byte 4 is the api
	buf[4] = f.API

	// BLANK 5: bytes 5..8 are the corrID, same function as BLANK 3
	binary.BigEndian.PutUint32(buf[5:9], uint32(f.CorrID))

	// BLANK 6: the payload goes from byte 9 onward
	copy(buf[9:], f.Payload)

	_, err := w.Write(buf) // ONE Write call, on purpose
	return err
}

func ReadFrame(r io.Reader) (Frame, error) {
	var lenBuf [4]byte

	// BLANK 7: read exactly 4 bytes. Which io function keeps reading until the buffer is full?
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return Frame{}, err // if nothing was read this is a clean io.EOF. Leave it as is.
	}

	// BLANK 8: turn the 4 bytes into a number (the reverse of BLANK 3)
	n := binary.BigEndian.Uint32(lenBuf[:])

	// BLANK 9: the smallest legal len is api(1) + corrID(4)
	if n < 5 {
		return Frame{}, ErrFrameTooSmall
	}
	// BLANK 10: reject anything over the limit BEFORE allocating
	if n > MaxFrameSize {
		return Frame{}, ErrFrameTooLarge
	}

	// BLANK 11: a fresh buffer of n bytes (new each call, so payloads never share memory)
	body := make([]byte, n)

	// BLANK 12: read exactly n bytes, same function as BLANK 7
	if _, err := io.ReadFull(r, body); err != nil {
		// BLANK 13: we are in the middle of a frame, so a plain io.EOF is wrong.
		// If err == io.EOF, change it to io.ErrUnexpectedEOF.
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return Frame{}, err
	}

	// BLANK 14: slice body = [api(1)][corrID(4)][payload...]
	return Frame{
		API:     body[0],
		CorrID:  binary.BigEndian.Uint32(body[1:5]),
		Payload: body[5:],
	}, nil
}
