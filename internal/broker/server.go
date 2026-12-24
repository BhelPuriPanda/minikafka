package broker

import (
	"errors"
	"net"
	"sync"

	"github.com/BhelPuriPanda/minikafka/internal/protocol"
)

type Server struct {
	ln            net.Listener
	wg            sync.WaitGroup
	numPartitions int
	mu            sync.Mutex // protects topics
	topics        map[string]*topic
}

// NewServer: every new topic gets numPartitions partitions.
func NewServer(numPartitions int) *Server {
	return &Server{numPartitions: numPartitions, topics: map[string]*topic{}}
}

func (s *Server) Listen(addr string) (string, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return "", err
	}
	s.ln = ln
	return ln.Addr().String(), nil
}

func (s *Server) getTopic(name string, create bool) *topic {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.topics[name]
	if t == nil && create {
		t = newTopic(s.numPartitions)
		s.topics[name] = t
	}
	return t
}

func (s *Server) Serve() error {
	for {
		c, err := s.ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.handleConn(c)
		}()
	}
}

// Close stops accepting, waits for connections to finish, then stops every partition writer.
func (s *Server) Close() {
	s.ln.Close()
	s.wg.Wait()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, t := range s.topics {
		t.stop()
	}
}

func (s *Server) handleConn(c net.Conn) {
	defer c.Close()
	for {
		f, err := protocol.ReadFrame(c)
		if err != nil {
			return
		}
		resp, ok := s.dispatch(f)
		if !ok {
			return
		}
		if err := protocol.WriteFrame(c, protocol.Frame{API: f.API, CorrID: f.CorrID, Payload: resp}); err != nil {
			return
		}
	}
}

func (s *Server) dispatch(f protocol.Frame) ([]byte, bool) {
	switch f.API {

	case protocol.APIProduce:
		req, err := protocol.DecodeProduceRequest(f.Payload)
		if err != nil {
			return protocol.ProduceResponse{Err: protocol.ErrCorruptRequest}.Encode(), true
		}
		t := s.getTopic(req.Topic, true)

		idx := req.Partition
		if idx == protocol.AutoPartition { // V1: is the client asking us to choose? which comparison?
			var key []byte
			if len(req.Records) > 0 {
				key = req.Records[0].Key
			}
			idx = int32(t.pick(key)) // V2: the topic method that chooses a partition
		}
		if idx < 0 || int(idx) >= len(t.parts) { // V3: which comparison means "too big to be valid"?
			return protocol.ProduceResponse{Err: protocol.ErrUnknownPartition}.Encode(), true
		}
		base := t.parts[idx].append(req.Records) // V4: the partition method that stores records
		return protocol.ProduceResponse{Err: protocol.ErrNone, Partition: idx, BaseOffset: base}.Encode(), true

	case protocol.APIFetch:
		req, err := protocol.DecodeFetchRequest(f.Payload)
		if err != nil {
			return protocol.FetchResponse{Err: protocol.ErrCorruptRequest}.Encode(), true
		}
		t := s.getTopic(req.Topic, false)
		if t == nil {
			return protocol.FetchResponse{Err: protocol.ErrUnknownTopic}.Encode(), true
		}
		if req.Partition < 0 || int(req.Partition) >= len(t.parts) { // V5: which comparison means "negative"?
			return protocol.FetchResponse{Err: protocol.ErrUnknownPartition}.Encode(), true
		}
		recs, hw, ok := t.parts[req.Partition].log.read(req.Offset, req.MaxBytes) // V6: the memLog read method
		if !ok {
			return protocol.FetchResponse{Err: protocol.ErrOffsetOutOfRange, HighWatermark: hw}.Encode(), true
		}
		return protocol.FetchResponse{Err: protocol.ErrNone, HighWatermark: hw, Records: recs}.Encode(), true
	}
	return nil, false
}
