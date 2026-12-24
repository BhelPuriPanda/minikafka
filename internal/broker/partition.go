package broker

import "github.com/BhelPuriPanda/minikafka/internal/protocol"

// appendReq is a "please append these records" message sent to a partition's writer goroutine.
type appendReq struct {
	recs  []protocol.Record
	reply chan uint64 // the writer sends the base offset back on this channel
}

// partition = one log + ONE goroutine that does all appends to it.
type partition struct {
	log    *memLog
	in     chan appendReq
	done   chan struct{} // closed to tell the writer to stop
	exited chan struct{} // closed by the writer once it has really stopped
}

func newPartition() *partition {
	p := &partition{
		log:    &memLog{},
		in:     make(chan appendReq, 64),
		done:   make(chan struct{}),
		exited: make(chan struct{}),
	}
	go p.run()
	return p
}

// run is the writer goroutine: it handles requests one at a time, forever, until told to stop.
func (p *partition) run() {
	defer close(p.exited)
	for {
		select {
		case req := <-p.in: // A1: the channel that carries incoming requests
			base := p.log.append(req.recs) // A2: the memLog method that stores records
			req.reply <- base              // A3: send the base offset back
		case <-p.done: // A4: the channel that signals "stop"
			return
		}
	}
}

// append is called by connection goroutines. It hands the work to the writer and waits for the answer.
func (p *partition) append(recs []protocol.Record) uint64 {
	reply := make(chan uint64, 1)               // buffered, so the writer never blocks on a requester that gave up
	p.in <- appendReq{recs: recs, reply: reply} // A5: an appendReq holding recs and reply
	return <-reply                              // A6: receive the writer's answer from reply
}

// stop tells the writer to quit and waits until it has.
func (p *partition) stop() {
	close(p.done) // A7: signal by closing the channel (a built-in function)
	<-p.exited    // A8: wait until the writer reports it has exited
}
