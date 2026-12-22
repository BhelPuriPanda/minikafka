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
	s := NewServer()
	addr, err := s.Listen("127.0.0.1:0") // port 0 = OS picks a free port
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

func produce(t *testing.T, c net.Conn, id uint32, topic string, vals ...string) protocol.ProduceResponse {
	t.Helper()
	var rs []protocol.Record
	for _, v := range vals {
		rs = append(rs, protocol.Record{Value: []byte(v)})
	}
	p := rpc(t, c, protocol.APIProduce, id, protocol.ProduceRequest{Topic: topic, Partition: protocol.AutoPartition, Records: rs}.Encode())
	r, err := protocol.DecodeProduceResponse(p)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func fetch(t *testing.T, c net.Conn, id uint32, topic string, offset uint64) protocol.FetchResponse {
	t.Helper()
	p := rpc(t, c, protocol.APIFetch, id, protocol.FetchRequest{Topic: topic, Offset: offset, MaxBytes: 1 << 20}.Encode())
	r, err := protocol.DecodeFetchResponse(p)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestProduceThenFetch(t *testing.T) {
	c := dial(t, startServer(t))

	if r := produce(t, c, 1, "orders", "one", "two"); r.Err != 0 || r.BaseOffset != 0 {
		t.Fatalf("%+v", r)
	}
	if r := produce(t, c, 2, "orders", "three"); r.BaseOffset != 2 {
		t.Fatalf("second batch base offset = %d, want 2", r.BaseOffset)
	}

	f := fetch(t, c, 3, "orders", 1) // replay from the middle
	if f.Err != 0 || f.HighWatermark != 3 || len(f.Records) != 2 {
		t.Fatalf("%+v", f)
	}
	if string(f.Records[0].Value) != "two" || f.Records[1].Offset != 2 {
		t.Fatalf("%+v", f.Records)
	}
}

func TestFetchEdgeCases(t *testing.T) {
	c := dial(t, startServer(t))
	produce(t, c, 1, "t", "a", "b")

	if f := fetch(t, c, 2, "t", 2); f.Err != 0 || len(f.Records) != 0 {
		t.Fatalf("caught-up fetch: %+v", f)
	}
	if f := fetch(t, c, 3, "t", 99); f.Err != protocol.ErrOffsetOutOfRange {
		t.Fatalf("offset past end: %+v", f)
	}
	if f := fetch(t, c, 4, "nope", 0); f.Err != protocol.ErrUnknownTopic {
		t.Fatalf("unknown topic: %+v", f)
	}
}

func TestTopicsAreIndependent(t *testing.T) {
	c := dial(t, startServer(t))
	produce(t, c, 1, "a", "x")
	if r := produce(t, c, 2, "b", "y"); r.BaseOffset != 0 {
		t.Fatalf("topic b should start at offset 0, got %d", r.BaseOffset)
	}
}

func TestTwoClientsSeeSameLog(t *testing.T) {
	addr := startServer(t)
	p, q := dial(t, addr), dial(t, addr)
	produce(t, p, 1, "t", "hello")
	if f := fetch(t, q, 1, "t", 0); len(f.Records) != 1 || string(f.Records[0].Value) != "hello" {
		t.Fatalf("%+v", f)
	}
}

func TestCorruptRequestGetsErrorNotCrash(t *testing.T) {
	c := dial(t, startServer(t))
	p := rpc(t, c, protocol.APIProduce, 1, []byte{0x00}) // far too short to be a ProduceRequest
	r, _ := protocol.DecodeProduceResponse(p)
	if r.Err != protocol.ErrCorruptRequest {
		t.Fatalf("%+v", r)
	}
	// The connection must still work afterwards.
	if r := produce(t, c, 2, "t", "ok"); r.Err != 0 {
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

func TestConcurrentProducers(t *testing.T) {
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
				req := protocol.ProduceRequest{Topic: "t", Records: []protocol.Record{{Value: []byte(fmt.Sprintf("%d-%d", p, i))}}}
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
	f := fetch(t, c, 1, "t", 0)
	if f.HighWatermark != producers*per || len(f.Records) != producers*per {
		t.Fatalf("hw=%d n=%d, want %d", f.HighWatermark, len(f.Records), producers*per)
	}
	for i, r := range f.Records {
		if r.Offset != uint64(i) {
			t.Fatalf("offset gap at %d: got %d", i, r.Offset)
		}
	}
}

// Many clients creating DIFFERENT topics at once hammer the topic map. Run with -race.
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
			req := protocol.ProduceRequest{Topic: fmt.Sprintf("topic-%d", i), Records: []protocol.Record{{Value: []byte("x")}}}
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
