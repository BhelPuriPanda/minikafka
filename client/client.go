// Package client is a small Go client library for MiniKafka.
package client

import (
	"fmt"
	"net"
	"sync"

	"github.com/BhelPuriPanda/minikafka/internal/protocol"
)

// BrokerError is an error code returned by the broker.
type BrokerError uint16

func (e BrokerError) Error() string {
	switch uint16(e) {
	case protocol.ErrUnknownTopic:
		return "broker: unknown topic"
	case protocol.ErrUnknownPartition:
		return "broker: unknown partition"
	case protocol.ErrOffsetOutOfRange:
		return "broker: offset out of range"
	case protocol.ErrCorruptRequest:
		return "broker: corrupt request"
	}
	return fmt.Sprintf("broker: error code %d", uint16(e))
}

// Conn is one TCP connection that does request/response calls.
type Conn struct {
	mu     sync.Mutex // one call at a time on a connection
	c      net.Conn
	nextID uint32
}

func Dial(addr string) (*Conn, error) {
	c, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, err
	}
	return &Conn{c: c}, nil
}

func (c *Conn) Close() error { return c.c.Close() }

// call sends one request frame and returns the payload of the matching response.
func (c *Conn) call(api uint8, payload []byte) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.nextID++
	id := c.nextID

	if err := protocol.WriteFrame(c.c, protocol.Frame{API: api, CorrID: id, Payload: payload}); err != nil { // C1: send a frame
		return nil, err
	}
	f, err := protocol.ReadFrame(c.c) // C2: read a frame
	if err != nil {
		return nil, err
	}
	if f.CorrID != id { // C3: the response must carry the id we sent
		return nil, fmt.Errorf("client: response corrID %d, expected %d", f.CorrID, id)
	}
	return f.Payload, nil
}

// ---- Producer ----

type Producer struct{ conn *Conn }

func NewProducer(addr string) (*Producer, error) {
	c, err := Dial(addr)
	if err != nil {
		return nil, err
	}
	return &Producer{conn: c}, nil
}

func (p *Producer) Close() error { return p.conn.Close() }

// Send publishes one record. The broker picks the partition (by key hash, or round-robin if key is empty).
// It returns the partition and offset the record was stored at.
func (p *Producer) Send(topic string, key, value []byte) (partition int32, offset uint64, err error) {
	req := protocol.ProduceRequest{
		Topic:     topic,
		Partition: protocol.AutoPartition, // C4: the constant that means "broker, you choose"
		Records:   []protocol.Record{{Key: key, Value: value}},
	}
	raw, err := p.conn.call(protocol.APIProduce, req.Encode()) // C5: the api number for Produce
	if err != nil {
		return 0, 0, err
	}
	resp, err := protocol.DecodeProduceResponse(raw) // C6: decode a ProduceResponse
	if err != nil {
		return 0, 0, err
	}
	if resp.Err != protocol.ErrNone { // C7: the constant meaning "no error"
		return 0, 0, BrokerError(resp.Err)
	}
	return resp.Partition, resp.BaseOffset, nil
}

// ---- Consumer ----

// Consumer reads ONE partition of a topic, remembering its own position.
type Consumer struct {
	conn      *Conn
	topic     string
	partition int32
	offset    uint64 // the next offset to fetch
}

func NewConsumer(addr, topic string, partition int32, startOffset uint64) (*Consumer, error) {
	c, err := Dial(addr)
	if err != nil {
		return nil, err
	}
	return &Consumer{conn: c, topic: topic, partition: partition, offset: startOffset}, nil
}

func (c *Consumer) Close() error { return c.conn.Close() }

// Offset returns the next offset this consumer will fetch.
func (c *Consumer) Offset() uint64 { return c.offset }

// Poll fetches the next batch (possibly empty if caught up) and moves the position forward.
func (c *Consumer) Poll(maxBytes uint32) ([]protocol.FetchedRecord, error) {
	req := protocol.FetchRequest{Topic: c.topic, Partition: c.partition, Offset: c.offset, MaxBytes: maxBytes} // C8: where to read from
	raw, err := c.conn.call(protocol.APIFetch, req.Encode())
	if err != nil {
		return nil, err
	}
	resp, err := protocol.DecodeFetchResponse(raw)
	if err != nil {
		return nil, err
	}
	if resp.Err != protocol.ErrNone {
		return nil, BrokerError(resp.Err)
	}
	if n := len(resp.Records); n > 0 {
		c.offset = resp.Records[n-1].Offset + 1 // C9: next offset = the LAST record's offset, plus one
	}
	return resp.Records, nil
}
