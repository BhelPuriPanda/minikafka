package broker

import (
	"hash/fnv"
	"sync/atomic"
)

type topic struct {
	parts []*partition
	rr    atomic.Uint32 // round-robin counter, safe to use from many goroutines
}

func newTopic(n int) *topic {
	t := &topic{}
	for i := 0; i < n; i++ {
		t.parts = append(t.parts, newPartition())
	}
	return t
}

func (t *topic) stop() {
	for _, p := range t.parts {
		p.stop()
	}
}

// partitionFor maps a key to a partition number in [0, n). Same key, same answer, always.
func partitionFor(key []byte, n int) int {
	h := fnv.New32()                  // T1: create a 32-bit FNV-1a hasher (look at the hash/fnv docs)
	h.Write(key)                      // T2: feed the key bytes into the hasher
	return int(h.Sum32() % uint32(n)) // T3: get the 32-bit hash value
}

// pick chooses a partition for a batch: by key hash if there is a key, otherwise round-robin.
func (t *topic) pick(key []byte) int {
	if len(key) == 0 { // T4: "no key" means the key has length...
		return int(t.rr.Add(1)-1) % len(t.parts) // T5: atomically add 1 and get the new value. T6: how many partitions are there?
	}
	return partitionFor(key, len(t.parts))
}
