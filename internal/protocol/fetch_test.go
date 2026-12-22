package protocol

import (
	"bytes"
	"testing"
)

func TestFetchRequestGolden(t *testing.T) {
	req := FetchRequest{Topic: "t", Partition: 2, Offset: 5, MaxBytes: 256}
	want := []byte{
		0x00, 0x01, 't', // topic
		0x00, 0x00, 0x00, 0x02, // partition
		0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05, // offset u64
		0x00, 0x00, 0x01, 0x00, // maxBytes u32
	}
	if got := req.Encode(); !bytes.Equal(got, want) {
		t.Fatalf("got % x\nwant % x", got, want)
	}
}

func TestFetchResponseRoundTrip(t *testing.T) {
	in := FetchResponse{Err: 0, HighWatermark: 10, Records: []FetchedRecord{
		{Offset: 8, Timestamp: 1700000000000, Key: []byte("a"), Value: []byte("b")},
		{Offset: 9, Timestamp: -5, Key: nil, Value: []byte("c")},
	}}
	out, err := DecodeFetchResponse(in.Encode())
	if err != nil {
		t.Fatal(err)
	}
	if out.HighWatermark != 10 || len(out.Records) != 2 {
		t.Fatalf("got %+v", out)
	}
	r := out.Records[0]
	if r.Offset != 8 || r.Timestamp != 1700000000000 || string(r.Key) != "a" || string(r.Value) != "b" {
		t.Fatalf("record 0: %+v", r)
	}
	if out.Records[1].Timestamp != -5 || out.Records[1].Offset != 9 {
		t.Fatalf("record 1: %+v", out.Records[1])
	}
}

func TestFetchEmptyResponse(t *testing.T) {
	out, err := DecodeFetchResponse(FetchResponse{HighWatermark: 3}.Encode())
	if err != nil || out.HighWatermark != 3 || len(out.Records) != 0 {
		t.Fatalf("%+v %v", out, err)
	}
}

func TestFetchTruncatedFailsCleanly(t *testing.T) {
	p := FetchResponse{HighWatermark: 1, Records: []FetchedRecord{{Offset: 0, Key: []byte("k"), Value: []byte("v")}}}.Encode()
	for i := 0; i < len(p); i++ {
		if _, err := DecodeFetchResponse(p[:i]); err == nil {
			t.Fatalf("prefix %d decoded without error", i)
		}
	}
	q := FetchRequest{Topic: "abc", Offset: 1, MaxBytes: 2}.Encode()
	for i := 0; i < len(q); i++ {
		if _, err := DecodeFetchRequest(q[:i]); err == nil {
			t.Fatalf("request prefix %d decoded without error", i)
		}
	}
}
