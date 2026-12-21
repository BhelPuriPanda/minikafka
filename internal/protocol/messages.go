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
