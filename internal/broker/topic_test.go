package broker

import (
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"
)

func TestPartitionForDeterministicAndInRange(t *testing.T) {
	for _, n := range []int{1, 2, 3, 7, 16} {
		for i := 0; i < 200; i++ {
			key := []byte(fmt.Sprintf("key-%d", i))
			a, b := partitionFor(key, n), partitionFor(key, n)
			if a != b {
				t.Fatalf("same key gave %d then %d", a, b)
			}
			if a < 0 || a >= n {
				t.Fatalf("partition %d out of range [0,%d)", a, n)
			}
		}
	}
}

func TestPartitionForSpreadsKeys(t *testing.T) {
	const n = 4
	counts := make([]int, n)
	for i := 0; i < 1000; i++ {
		counts[partitionFor([]byte(fmt.Sprintf("key-%d", i)), n)]++
	}
	for p, c := range counts {
		if c < 150 { // a fair spread is ~250 each
			t.Fatalf("partition %d got only %d of 1000 keys: %v", p, c, counts)
		}
	}
}

func TestPickRoundRobinWithoutKey(t *testing.T) {
	tp := newTopic(3)
	defer tp.stop()
	want := []int{0, 1, 2, 0, 1, 2}
	for i, w := range want {
		if got := tp.pick(nil); got != w {
			t.Fatalf("pick #%d = %d, want %d", i, got, w)
		}
	}
}

func TestPickUsesKeyHash(t *testing.T) {
	tp := newTopic(3)
	defer tp.stop()
	for i := 0; i < 50; i++ {
		key := []byte(fmt.Sprintf("user-%d", i))
		if got, want := tp.pick(key), partitionFor(key, 3); got != want {
			t.Fatalf("pick = %d, partitionFor = %d", got, want)
		}
	}
}

func TestPartitionAppendsThroughWriter(t *testing.T) {
	p := newPartition()
	defer p.stop()
	if base := p.append(recs("a", "b")); base != 0 {
		t.Fatalf("base = %d, want 0", base)
	}
	if base := p.append(recs("c")); base != 2 {
		t.Fatalf("base = %d, want 2", base)
	}
	got, hw, _ := p.log.read(0, 1<<20)
	if hw != 3 || len(got) != 3 || string(got[2].Value) != "c" {
		t.Fatalf("hw=%d %+v", hw, got)
	}
}

// 16 goroutines, one record each per call: every returned base offset must be unique and gap-free.
func TestPartitionConcurrentAppends(t *testing.T) {
	p := newPartition()
	defer p.stop()
	var mu sync.Mutex
	var bases []int
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				b := p.append(recs("x"))
				mu.Lock()
				bases = append(bases, int(b))
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	sort.Ints(bases)
	for i, b := range bases {
		if b != i {
			t.Fatalf("base offsets are not 0..%d: bases[%d] = %d", len(bases)-1, i, b)
		}
	}
}

// stop() must wait for the writer goroutine to really exit (no goroutine leak).
func TestPartitionStopWaitsForWriter(t *testing.T) {
	p := newPartition()
	finished := make(chan struct{})
	go func() { p.stop(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("stop() did not return")
	}
	select {
	case <-p.exited:
	default:
		t.Fatal("stop() returned but the writer goroutine has not exited")
	}
}
