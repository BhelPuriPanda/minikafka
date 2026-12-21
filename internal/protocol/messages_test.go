package protocol

import (
	"bytes"
	"testing"
)

func TestProduceRequestGolden(t *testing.T) {
	req := ProduceRequest{
		Topic:     "ab",
		Partition: 1,
		Records:   []Record{{Key: []byte("k"), Value: []byte("vv")}},
	}
	want := []byte{
		0x00, 0x02, 'a', 'b', // topic: len u16 + bytes
		0x00, 0x00, 0x00, 0x01, // partition i32
		0x00, 0x00, 0x00, 0x01, // record count u32
		0x00, 0x00, 0x00, 0x01, 'k', // key: len u32 + bytes
		0x00, 0x00, 0x00, 0x02, 'v', 'v', // value: len u32 + bytes
	}
	if got := req.Encode(); !bytes.Equal(got, want) {
		t.Fatalf("encoded bytes\n got % x\nwant % x", got, want)
	}
}

func TestProduceRequestRoundTrip(t *testing.T) {
	in := ProduceRequest{Topic: "orders", Partition: AutoPartition, Records: []Record{
		{Key: []byte("k1"), Value: []byte("v1")},
		{Key: nil, Value: []byte("no key")}, // empty key is allowed
		{Key: []byte("k3"), Value: nil},     // empty value is allowed
	}}
	out, err := DecodeProduceRequest(in.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if out.Topic != "orders" || out.Partition != -1 || len(out.Records) != 3 {
		t.Fatalf("got %+v", out)
	}
	if string(out.Records[0].Key) != "k1" || string(out.Records[1].Value) != "no key" ||
		len(out.Records[1].Key) != 0 || string(out.Records[2].Key) != "k3" || len(out.Records[2].Value) != 0 {
		t.Fatalf("records wrong: %+v", out.Records)
	}
}

func TestProduceResponseRoundTrip(t *testing.T) {
	in := ProduceResponse{Err: 3, Partition: 2, BaseOffset: 1 << 40}
	out, err := DecodeProduceResponse(in.Encode())
	if err != nil || out != in {
		t.Fatalf("got %+v err=%v", out, err)
	}
}

// Cutting a valid message anywhere must return an error and never panic.
func TestTruncatedMessagesFailCleanly(t *testing.T) {
	req := ProduceRequest{Topic: "abc", Records: []Record{{Key: []byte("k"), Value: []byte("vvvv")}}}.Encode()
	for i := 0; i < len(req); i++ {
		if _, err := DecodeProduceRequest(req[:i]); err == nil {
			t.Fatalf("request prefix of %d bytes decoded without error", i)
		}
	}
	resp := ProduceResponse{Err: 1, Partition: 2, BaseOffset: 3}.Encode()
	for i := 0; i < len(resp); i++ {
		if _, err := DecodeProduceResponse(resp[:i]); err == nil {
			t.Fatalf("response prefix of %d bytes decoded without error", i)
		}
	}
}

// A count of 4 billion records in a tiny message must fail cleanly, not hang or crash.
func TestHostileRecordCount(t *testing.T) {
	p := []byte{
		0x00, 0x01, 't', // topic "t"
		0x00, 0x00, 0x00, 0x00, // partition 0
		0xFF, 0xFF, 0xFF, 0xFF, // count = 4294967295
	}
	if _, err := DecodeProduceRequest(p); err == nil {
		t.Fatal("expected an error for an absurd record count")
	}
}
