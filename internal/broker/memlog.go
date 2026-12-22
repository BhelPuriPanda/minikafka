package broker

import (
	"sync"
	"time"

	"github.com/BhelPuriPanda/minikafka/internal/protocol"
)

// memLog is one partition's records, kept in memory (milestone 4 moves this to disk).
// The offset of a record is its index in recs.
type memLog struct {
	mu   sync.RWMutex // many readers OR one writer
	recs []protocol.FetchedRecord
}

// append stores the records, gives each an offset, and returns the offset of the first one.
func (l *memLog) append(rs []protocol.Record) uint64 {
	l.mu.Lock()         // BLANK 1: writing, so take the exclusive lock
	defer l.mu.Unlock() // BLANK 2: release it when the function returns

	base := uint64(len(l.recs)) // the next free offset
	now := time.Now().UnixMilli()
	for i, r := range rs {
		l.recs = append(l.recs, protocol.FetchedRecord{
			Offset:    base + uint64(i), // BLANK 3: base plus this record's position in the batch (as uint64)
			Timestamp: now,
			Key:       r.Key,
			Value:     r.Value,
		})
	}
	return base
}

// read returns records starting at `offset`.
// It stops before adding a record that would push the total size over maxBytes,
// BUT always returns at least one record if there is one (else a big record would block a consumer forever).
// hw is the high watermark: the offset the next record will get.
// ok is false if offset is beyond hw.
func (l *memLog) read(offset uint64, maxBytes uint32) (recs []protocol.FetchedRecord, hw uint64, ok bool) {
	l.mu.RLock()         // BLANK 4: only reading, so take the shared lock
	defer l.mu.RUnlock() // BLANK 5: the matching release

	hw = uint64(len(l.recs)) // BLANK 6: how many records exist (as uint64)

	if offset >= hw { // BLANK 7: which comparison means "past the end"? (offset == hw is still fine: it just returns nothing)
		return nil, hw, false
	}

	size := uint32(0)
	for i := offset; i < hw; i++ {
		r := l.recs[i]
		sz := uint32(20 + len(r.Key) + len(r.Value)) // approximate record size
		if len(recs) > 0 && size+sz > maxBytes {     // BLANK 8: stop if adding this record would exceed maxBytes
			break
		}
		size += sz
		recs = append(recs, r)
	}
	return recs, hw, true
}
