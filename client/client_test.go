package client

import (
	"errors"
	"fmt"
	"testing"

	"github.com/BhelPuriPanda/minikafka/internal/broker"
)

func startBroker(t *testing.T) string {
	t.Helper()
	s := broker.NewServer(3)
	addr, err := s.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go s.Serve()
	t.Cleanup(s.Close) // runs AFTER the client cleanups below, so connections are already closed
	return addr
}

func newProducer(t *testing.T, addr string) *Producer {
	t.Helper()
	p, err := NewProducer(addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.Close() })
	return p
}

func newConsumer(t *testing.T, addr, topic string, part int32, start uint64) *Consumer {
	t.Helper()
	c, err := NewConsumer(addr, topic, part, start)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestSendAndPoll(t *testing.T) {
	addr := startBroker(t)
	p := newProducer(t, addr)

	part, off, err := p.Send("orders", []byte("user-1"), []byte("first"))
	if err != nil || off != 0 {
		t.Fatalf("part=%d off=%d err=%v", part, off, err)
	}
	if _, _, err := p.Send("orders", []byte("user-1"), []byte("second")); err != nil {
		t.Fatal(err)
	}

	c := newConsumer(t, addr, "orders", part, 0)
	recs, err := c.Poll(1 << 20)
	if err != nil || len(recs) != 2 {
		t.Fatalf("recs=%v err=%v", recs, err)
	}
	if string(recs[0].Value) != "first" || string(recs[1].Value) != "second" || string(recs[0].Key) != "user-1" {
		t.Fatalf("%+v", recs)
	}
	if c.Offset() != 2 {
		t.Fatalf("consumer offset = %d, want 2", c.Offset())
	}
}

func TestPollAdvancesAndEventuallyEmpty(t *testing.T) {
	addr := startBroker(t)
	p := newProducer(t, addr)
	var part int32
	for i := 0; i < 5; i++ {
		var err error
		part, _, err = p.Send("t", []byte("k"), []byte(fmt.Sprint(i)))
		if err != nil {
			t.Fatal(err)
		}
	}
	c := newConsumer(t, addr, "t", part, 0)

	// tiny maxBytes => one record per poll; we must walk through 0,1,2,3,4 in order with no repeats
	for want := 0; want < 5; want++ {
		recs, err := c.Poll(1)
		if err != nil || len(recs) != 1 || string(recs[0].Value) != fmt.Sprint(want) {
			t.Fatalf("poll %d: recs=%+v err=%v", want, recs, err)
		}
	}
	recs, err := c.Poll(1 << 20)
	if err != nil || len(recs) != 0 {
		t.Fatalf("caught-up poll: recs=%v err=%v", recs, err)
	}
	// new data shows up on the next poll
	if _, _, err := p.Send("t", []byte("k"), []byte("late")); err != nil {
		t.Fatal(err)
	}
	if recs, _ := c.Poll(1 << 20); len(recs) != 1 || string(recs[0].Value) != "late" {
		t.Fatalf("%+v", recs)
	}
}

func TestPerKeyOrdering(t *testing.T) {
	addr := startBroker(t)
	p := newProducer(t, addr)
	parts := map[string]int32{}
	for i := 0; i < 30; i++ {
		for _, k := range []string{"alice", "bob", "carol"} {
			part, _, err := p.Send("events", []byte(k), []byte(fmt.Sprintf("%s-%d", k, i)))
			if err != nil {
				t.Fatal(err)
			}
			if prev, ok := parts[k]; ok && prev != part {
				t.Fatalf("key %s moved from partition %d to %d", k, prev, part)
			}
			parts[k] = part
		}
	}
	for k, part := range parts {
		c := newConsumer(t, addr, "events", part, 0)
		recs, _ := c.Poll(1 << 20)
		next := 0
		for _, r := range recs {
			if string(r.Key) != k {
				continue // another key sharing this partition
			}
			if want := fmt.Sprintf("%s-%d", k, next); string(r.Value) != want {
				t.Fatalf("key %s: got %q, want %q (ordering broken)", k, r.Value, want)
			}
			next++
		}
		if next != 30 {
			t.Fatalf("key %s: saw %d records, want 30", k, next)
		}
	}
}

func TestTwoConsumersReadIndependently(t *testing.T) {
	addr := startBroker(t)
	p := newProducer(t, addr)
	part, _, _ := p.Send("t", []byte("k"), []byte("a"))
	p.Send("t", []byte("k"), []byte("b"))

	c1 := newConsumer(t, addr, "t", part, 0)
	c2 := newConsumer(t, addr, "t", part, 1) // starts later: replay from the middle
	r1, _ := c1.Poll(1 << 20)
	r2, _ := c2.Poll(1 << 20)
	if len(r1) != 2 || len(r2) != 1 || string(r2[0].Value) != "b" {
		t.Fatalf("r1=%+v r2=%+v", r1, r2)
	}
}

func TestBrokerErrorsSurface(t *testing.T) {
	addr := startBroker(t)
	c := newConsumer(t, addr, "does-not-exist", 0, 0)
	if _, err := c.Poll(1024); !errors.Is(err, BrokerError(1)) {
		t.Fatalf("want unknown-topic error, got %v", err)
	}
	p := newProducer(t, addr)
	p.Send("t", []byte("k"), []byte("v"))
	bad := newConsumer(t, addr, "t", 7, 0)
	if _, err := bad.Poll(1024); !errors.Is(err, BrokerError(2)) {
		t.Fatalf("want unknown-partition error, got %v", err)
	}
}
