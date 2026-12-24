package broker

import (
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/BhelPuriPanda/minikafka/internal/protocol"
)

func startServer(t *testing.T) string {
	t.Helper()
	s := NewServer(3) // every topic has 3 partitions in these tests
	addr, err := s.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go s.Serve()
	t.Cleanup(s.Close)
	return addr
}

func dial(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func rpc(t *testing.T, c net.Conn, api uint8, id uint32, payload []byte) []byte {
	t.Helper()
	if err := protocol.WriteFrame(c, protocol.Frame{API: api, CorrID: id, Payload: payload}); err != nil {
		t.Fatal(err)
	}
	f, err := protocol.ReadFrame(c)
	if err != nil {
		t.Fatal(err)
	}
	if f.CorrID != id || f.API != api {
		t.Fatalf("response api/corrID = %d/%d, want %d/%d", f.API, f.CorrID, api, id)
	}
	return f.Payload
}

// produceTo sends one batch (no keys) to an explicit partition.
func produceTo(t *testing.T, c net.Conn, id uint32, topic string, part int32, vals ...string) protocol.ProduceResponse {
	t.Helper()
	var rs []protocol.Record
	for _, v := range vals {
		rs = append(rs, protocol.Record{Value: []byte(v)})
	}
	return produceRecs(t, c, id, topic, part, rs)
}

func produceRecs(t *testing.T, c net.Conn, id uint32, topic string, part int32, rs []protocol.Record) protocol.ProduceResponse {
	t.Helper()
	p := rpc(t, c, protocol.APIProduce, id, protocol.ProduceRequest{Topic: topic, Partition: part, Records: rs}.Encode())
	r, err := protocol.DecodeProduceResponse(p)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func fetchFrom(t *testing.T, c net.Conn, id uint32, topic string, part int32, offset uint64) protocol.FetchResponse {
	t.Helper()
	p := rpc(t, c, protocol.APIFetch, id, protocol.FetchRequest{Topic: topic, Partition: part, Offset: offset, MaxBytes: 1 << 20}.Encode())
	r, err := protocol.DecodeFetchResponse(p)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestProduceThenFetch(t *testing.T) {
	c := dial(t, startServer(t))

	if r := produceTo(t, c, 1, "orders", 0, "one", "two"); r.Err != 0 || r.BaseOffset != 0 || r.Partition != 0 {
		t.Fatalf("%+v", r)
	}
	if r := produceTo(t, c, 2, "orders", 0, "three"); r.BaseOffset != 2 {
		t.Fatalf("second batch base offset = %d, want 2", r.BaseOffset)
	}
	f := fetchFrom(t, c, 3, "orders", 0, 1)
	if f.Err != 0 || f.HighWatermark != 3 || len(f.Records) != 2 {
		t.Fatalf("%+v", f)
	}
	if string(f.Records[0].Value) != "two" || f.Records[1].Offset != 2 {
		t.Fatalf("%+v", f.Records)
	}
}

func TestPartitionsHaveIndependentOffsets(t *testing.T) {
	c := dial(t, startServer(t))
	for p := int32(0); p < 3; p++ {
		if r := produceTo(t, c, uint32(p), "t", p, "a", "b"); r.BaseOffset != 0 || r.Partition != p {
			t.Fatalf("partition %d: %+v (each partition starts at offset 0)", p, r)
		}
	}
	// data written to partition 1 is not visible in partition 2
	produceTo(t, c, 10, "t", 1, "only-in-1")
	if f := fetchFrom(t, c, 11, "t", 2, 0); f.HighWatermark != 2 {
		t.Fatalf("partition 2 hw = %d, want 2", f.HighWatermark)
	}
}

func TestFetchEdgeCases(t *testing.T) {
	c := dial(t, startServer(t))
	produceTo(t, c, 1, "t", 0, "a", "b")

	if f := fetchFrom(t, c, 2, "t", 0, 2); f.Err != 0 || len(f.Records) != 0 {
		t.Fatalf("caught-up fetch: %+v", f)
	}
	if f := fetchFrom(t, c, 3, "t", 0, 99); f.Err != protocol.ErrOffsetOutOfRange {
		t.Fatalf("offset past end: %+v", f)
	}
	if f := fetchFrom(t, c, 4, "nope", 0, 0); f.Err != protocol.ErrUnknownTopic {
		t.Fatalf("unknown topic: %+v", f)
	}
	if f := fetchFrom(t, c, 5, "t", 3, 0); f.Err != protocol.ErrUnknownPartition {
		t.Fatalf("partition 3 of 3: %+v", f)
	}
	if f := fetchFrom(t, c, 6, "t", -1, 0); f.Err != protocol.ErrUnknownPartition {
		t.Fatalf("partition -1 on fetch: %+v", f)
	}
}

func TestProduceToBadPartition(t *testing.T) {
	c := dial(t, startServer(t))
	for _, p := range []int32{3, 100, -2} {
		if r := produceTo(t, c, 1, "t", p, "x"); r.Err != protocol.ErrUnknownPartition {
			t.Fatalf("partition %d: %+v", p, r)
		}
	}
}

func TestSameKeyGoesToSamePartition(t *testing.T) {
	c := dial(t, startServer(t))
	first := int32(-100)
	for i := 0; i < 10; i++ {
		r := produceRecs(t, c, uint32(i), "t", protocol.AutoPartition,
			[]protocol.Record{{Key: []byte("user-42"), Value: []byte(fmt.Sprint(i))}})
		if r.Err != 0 {
			t.Fatalf("%+v", r)
		}
		if i == 0 {
			first = r.Partition
		}
		if r.Partition != first || r.BaseOffset != uint64(i) {
			t.Fatalf("send %d: partition %d (want %d), offset %d (want %d)", i, r.Partition, first, r.BaseOffset, i)
		}
	}
}

func TestDifferentKeysSpreadAcrossPartitions(t *testing.T) {
	c := dial(t, startServer(t))
	seen := map[int32]bool{}
	for i := 0; i < 60; i++ {
		r := produceRecs(t, c, uint32(i), "t", protocol.AutoPartition,
			[]protocol.Record{{Key: []byte(fmt.Sprintf("user-%d", i)), Value: []byte("x")}})
		seen[r.Partition] = true
	}
	if len(seen) != 3 {
		t.Fatalf("60 different keys used only partitions %v", seen)
	}
}

func TestNoKeyIsRoundRobin(t *testing.T) {
	c := dial(t, startServer(t))
	want := []int32{0, 1, 2, 0, 1, 2}
	for i, w := range want {
		r := produceRecs(t, c, uint32(i), "t", protocol.AutoPartition, []protocol.Record{{Value: []byte("x")}})
		if r.Partition != w {
			t.Fatalf("send %d went to partition %d, want %d", i, r.Partition, w)
		}
	}
}

func TestTopicsAreIndependent(t *testing.T) {
	c := dial(t, startServer(t))
	produceTo(t, c, 1, "a", 0, "x")
	if r := produceTo(t, c, 2, "b", 0, "y"); r.BaseOffset != 0 {
		t.Fatalf("topic b should start at offset 0, got %d", r.BaseOffset)
	}
}

func TestTwoClientsSeeSameLog(t *testing.T) {
	addr := startServer(t)
	p, q := dial(t, addr), dial(t, addr)
	produceTo(t, p, 1, "t", 0, "hello")
	if f := fetchFrom(t, q, 1, "t", 0, 0); len(f.Records) != 1 || string(f.Records[0].Value) != "hello" {
		t.Fatalf("%+v", f)
	}
}

func TestCorruptRequestGetsErrorNotCrash(t *testing.T) {
	c := dial(t, startServer(t))
	p := rpc(t, c, protocol.APIProduce, 1, []byte{0x00})
	r, _ := protocol.DecodeProduceResponse(p)
	if r.Err != protocol.ErrCorruptRequest {
		t.Fatalf("%+v", r)
	}
	if r := produceTo(t, c, 2, "t", 0, "ok"); r.Err != 0 {
		t.Fatalf("%+v", r)
	}
}

func TestUnknownAPIClosesConnection(t *testing.T) {
	c := dial(t, startServer(t))
	_ = protocol.WriteFrame(c, protocol.Frame{API: 99, CorrID: 1})
	c.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := protocol.ReadFrame(c); err != io.EOF {
		t.Fatalf("want io.EOF (server closed), got %v", err)
	}
}

// 8 producers x 200 sends spread across all 3 partitions. Each partition must end up gap-free.
func TestConcurrentProducersAcrossPartitions(t *testing.T) {
	addr := startServer(t)
	const producers, per = 8, 200
	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			c, err := net.Dial("tcp", addr)
			if err != nil {
				t.Error(err)
				return
			}
			defer c.Close()
			for i := 0; i < per; i++ {
				req := protocol.ProduceRequest{Topic: "t", Partition: int32((p + i) % 3),
					Records: []protocol.Record{{Value: []byte(fmt.Sprintf("%d-%d", p, i))}}}
				if err := protocol.WriteFrame(c, protocol.Frame{API: protocol.APIProduce, CorrID: uint32(i), Payload: req.Encode()}); err != nil {
					t.Error(err)
					return
				}
				if _, err := protocol.ReadFrame(c); err != nil {
					t.Error(err)
					return
				}
			}
		}(p)
	}
	wg.Wait()

	c := dial(t, addr)
	total := 0
	for part := int32(0); part < 3; part++ {
		f := fetchFrom(t, c, uint32(part), "t", part, 0)
		for i, r := range f.Records {
			if r.Offset != uint64(i) {
				t.Fatalf("partition %d: offset gap at %d: got %d", part, i, r.Offset)
			}
		}
		total += len(f.Records)
	}
	if total != producers*per {
		t.Fatalf("total records %d, want %d", total, producers*per)
	}
}

func TestConcurrentNewTopics(t *testing.T) {
	addr := startServer(t)
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c, err := net.Dial("tcp", addr)
			if err != nil {
				t.Error(err)
				return
			}
			defer c.Close()
			req := protocol.ProduceRequest{Topic: fmt.Sprintf("topic-%d", i), Partition: protocol.AutoPartition,
				Records: []protocol.Record{{Value: []byte("x")}}}
			if err := protocol.WriteFrame(c, protocol.Frame{API: protocol.APIProduce, CorrID: 1, Payload: req.Encode()}); err != nil {
				t.Error(err)
				return
			}
			if _, err := protocol.ReadFrame(c); err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
}
