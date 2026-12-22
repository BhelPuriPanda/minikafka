package protocol

import "encoding/binary"

// AutoPartition means "broker, pick the partition from the key".
const AutoPartition int32 = -1

type Record struct {
	Key   []byte
	Value []byte
}

type ProduceRequest struct {
	Topic     string
	Partition int32
	Records   []Record
}

func (m ProduceRequest) Encode() []byte {
	var b []byte
	b = putStr(b, m.Topic)                                       // BLANK 1: the topic
	b = binary.BigEndian.AppendUint32(b, uint32(m.Partition))    // BLANK 2: the partition, converted to uint32
	b = binary.BigEndian.AppendUint32(b, uint32(len(m.Records))) // BLANK 3: how many records there are, as uint32
	for _, r := range m.Records {
		b = putBytes(b, r.Key)   // BLANK 4: the key
		b = putBytes(b, r.Value) // BLANK 5: the value
	}
	return b
}

func DecodeProduceRequest(p []byte) (ProduceRequest, error) {
	d := dec{b: p}

	// Fields must be read in the SAME order the encoder wrote them.
	m := ProduceRequest{
		Topic:     d.str(), // BLANK 6: which dec method reads a str?
		Partition: d.i32(), // BLANK 7: which dec method reads an int32?
	}

	n := d.u32() // BLANK 8: the record count is a u32

	for i := uint32(0); i < n && d.err == nil; i++ {
		m.Records = append(m.Records, Record{
			Key:   d.bytes(), // BLANK 9: which dec method reads "bytes"?
			Value: d.bytes(), // BLANK 10: same method
		})
	}

	return m, d.err // d.err is set if ANY read above ran out of bytes
}

type ProduceResponse struct {
	Err        uint16
	Partition  int32
	BaseOffset uint64
}

func (m ProduceResponse) Encode() []byte {
	var b []byte
	b = binary.BigEndian.AppendUint16(b, m.Err)               // BLANK 11: the error code
	b = binary.BigEndian.AppendUint32(b, uint32(m.Partition)) // BLANK 12: the partition, as uint32
	b = binary.BigEndian.AppendUint64(b, m.BaseOffset)        // BLANK 13: the base offset
	return b
}

func DecodeProduceResponse(p []byte) (ProduceResponse, error) {
	d := dec{b: p}
	m := ProduceResponse{
		Err:        d.u16(), // BLANK 14: u16
		Partition:  d.i32(), // BLANK 15: int32
		BaseOffset: d.u64(), // BLANK 16: u64
	}
	return m, d.err
}

// ---- Fetch ----

type FetchRequest struct {
	Topic     string
	Partition int32
	Offset    uint64
	MaxBytes  uint32
}

func (m FetchRequest) Encode() []byte {
	var b []byte
	b = putStr(b, m.Topic)
	b = binary.BigEndian.AppendUint32(b, uint32(m.Partition))
	b = binary.BigEndian.AppendUint64(b, m.Offset)
	b = binary.BigEndian.AppendUint32(b, m.MaxBytes)
	return b
}

func DecodeFetchRequest(p []byte) (FetchRequest, error) {
	d := dec{b: p}
	m := FetchRequest{
		Topic:     d.str(),
		Partition: d.i32(),
		Offset:    d.u64(),
		MaxBytes:  d.u32(),
	}
	return m, d.err
}

type FetchedRecord struct {
	Offset    uint64
	Timestamp int64 // unix milliseconds, set by the broker
	Key       []byte
	Value     []byte
}

// HighWatermark = the offset the NEXT produced record will get.
// Consumer lag later = HighWatermark - consumer's offset.
type FetchResponse struct {
	Err           uint16
	HighWatermark uint64
	Records       []FetchedRecord
}

func (m FetchResponse) Encode() []byte {
	var b []byte
	b = binary.BigEndian.AppendUint16(b, m.Err)                  // F1: the error code
	b = binary.BigEndian.AppendUint64(b, m.HighWatermark)        // F2: the high watermark
	b = binary.BigEndian.AppendUint32(b, uint32(len(m.Records))) // F3: number of records, as uint32
	for _, r := range m.Records {
		b = binary.BigEndian.AppendUint64(b, r.Offset)            // F4: the record's offset
		b = binary.BigEndian.AppendUint64(b, uint64(r.Timestamp)) // F5: the timestamp (an int64, so convert to uint64)
		b = putBytes(b, r.Key)                                    // F6: key
		b = putBytes(b, r.Value)                                  // F7: value
	}
	return b
}

func DecodeFetchResponse(p []byte) (FetchResponse, error) {
	d := dec{b: p}
	m := FetchResponse{
		Err:           d.u16(), // F8: u16
		HighWatermark: d.u64(), // F9: u64
	}
	n := d.u32() // F10: the count (u32)
	for i := uint32(0); i < n && d.err == nil; i++ {
		m.Records = append(m.Records, FetchedRecord{
			Offset:    d.u64(),   // F11: u64
			Timestamp: d.i64(),   // F12: the int64 reader you just added
			Key:       d.bytes(), // F13: bytes
			Value:     d.bytes(), // F14: bytes
		})
	}
	return m, d.err
}
