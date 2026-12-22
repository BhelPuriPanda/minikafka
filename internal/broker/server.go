package broker

import (
	"errors"
	"net"
	"sync"

	"github.com/BhelPuriPanda/minikafka/internal/protocol"
)

type Server struct {
	ln   net.Listener
	wg   sync.WaitGroup // counts live connection goroutines, so Close can wait for them
	mu   sync.Mutex     // protects the logs map
	logs map[string]*memLog
}

func NewServer() *Server { return &Server{logs: map[string]*memLog{}} }

// Listen binds the address and returns the real one (use "127.0.0.1:0" in tests to get a free port).
func (s *Server) Listen(addr string) (string, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return "", err
	}
	s.ln = ln
	return ln.Addr().String(), nil
}

// getLog finds a topic's log, optionally creating it. A Go map is NOT safe for
// concurrent use, so every access goes through s.mu.
func (s *Server) getLog(name string, create bool) *memLog {
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.logs[name]
	if l == nil && create {
		l = &memLog{}
		s.logs[name] = l
	}
	return l
}

func (s *Server) Serve() error {
	for {
		c, err := s.ln.Accept() // S1: wait for the next client connection
		if err != nil {
			if errors.Is(err, net.ErrClosed) { // Close() was called: normal shutdown
				return nil
			}
			return err
		}
		s.wg.Add(1)
		go func() { // S2: run this in its own goroutine (one per connection)
			defer s.wg.Done()
			s.handleConn(c)
		}()
	}
}

func (s *Server) Close() {
	s.ln.Close()
	s.wg.Wait()
}

// handleConn serves one client: read a request, answer it, repeat until the client leaves.
func (s *Server) handleConn(c net.Conn) {
	defer c.Close()
	for {
		f, err := protocol.ReadFrame(c) // S3: read one frame from the connection
		if err != nil {
			return // client closed, or sent garbage: either way this connection is done
		}
		resp, ok := s.dispatch(f)
		if !ok {
			return // unknown api: drop the connection
		}
		// S4: send the response frame. It must echo the request's api and corrID.
		err = protocol.WriteFrame(c, protocol.Frame{API: f.API, CorrID: f.CorrID, Payload: resp}) // S4 function, S5, S6
		if err != nil {
			return
		}
	}
}

// dispatch turns one request frame into one response payload.
// The bool is false if the api number is unknown.
func (s *Server) dispatch(f protocol.Frame) ([]byte, bool) {
	switch f.API {

	case protocol.APIProduce:
		req, err := protocol.DecodeProduceRequest(f.Payload)
		if err != nil {
			return protocol.ProduceResponse{Err: protocol.ErrCorruptRequest}.Encode(), true
		}
		l := s.getLog(req.Topic, true)                                                                        // S7: producing to a new topic should create it: true or false?
		base := l.append(req.Records)                                                                         // S8: the memLog method that stores records
		return protocol.ProduceResponse{Err: protocol.ErrNone, Partition: 0, BaseOffset: base}.Encode(), true // S9

	case protocol.APIFetch:
		req, err := protocol.DecodeFetchRequest(f.Payload)
		if err != nil {
			return protocol.FetchResponse{Err: protocol.ErrCorruptRequest}.Encode(), true
		}
		l := s.getLog(req.Topic, false) // S10: fetching must NOT create a topic: true or false?
		if l == nil {
			return protocol.FetchResponse{Err: protocol.ErrUnknownTopic}.Encode(), true
		}
		recs, hw, ok := l.read(req.Offset, req.MaxBytes) // S11: the memLog method that reads
		if !ok {
			return protocol.FetchResponse{Err: protocol.ErrOffsetOutOfRange, HighWatermark: hw}.Encode(), true
		}
		return protocol.FetchResponse{Err: protocol.ErrNone, HighWatermark: hw, Records: recs}.Encode(), true // S12
	}

	return nil, false
}
