package broker

import (
	"fmt"
	"sync"
	"testing"

	"github.com/BhelPuriPanda/minikafka/internal/protocol"
)

func recs(vals ...string) []protocol.Record {
	var out []protocol.Record
	for _, v := range vals {
		out = append(out, protocol.Record{Value: []byte(v)})
	}
	return out
}

func TestAppendAssignsOffsets(t *testing.T) {
	var l memLog
	if base := l.append(recs("a", "b", "c")); base != 0 {
		t.Fatalf("first base = %d, want 0", base)
	}
	if base := l.append(recs("d")); base != 3 {
		t.Fatalf("second base = %d, want 3", base)
	}
	got, hw, ok := l.read(0, 1<<20)
	if !ok || hw != 4 || len(got) != 4 {
		t.Fatalf("ok=%v hw=%d n=%d", ok, hw, len(got))
	}
	for i, r := range got {
		if r.Offset != uint64(i) {
			t.Fatalf("record %d has offset %d", i, r.Offset)
		}
	}
	if string(got[3].Value) != "d" || got[3].Timestamp == 0 {
		t.Fatalf("%+v", got[3])
	}
}

func TestReadFromMiddle(t *testing.T) {
	var l memLog
	l.append(recs("a", "b", "c", "d"))
	got, _, ok := l.read(2, 1<<20)
	if !ok || len(got) != 2 || string(got[0].Value) != "c" {
		t.Fatalf("%v %+v", ok, got)
	}
}

func TestReadAtAndPastEnd(t *testing.T) {
	var l memLog
	l.append(recs("a", "b"))
	got, hw, ok := l.read(2, 100) // exactly at the end: fine, just empty
	if !ok || hw != 2 || len(got) != 0 {
		t.Fatalf("at end: ok=%v hw=%d n=%d", ok, hw, len(got))
	}
	if _, _, ok := l.read(3, 100); ok { // past the end: not ok
		t.Fatal("offset beyond end must return ok=false")
	}
}

func TestReadRespectsMaxBytes(t *testing.T) {
	var l memLog
	l.append(recs("aaaaaaaaaa", "bbbbbbbbbb", "cccccccccc")) // each is 30 by our size formula
	got, _, _ := l.read(0, 45)
	if len(got) != 1 {
		t.Fatalf("maxBytes=45 should fit 1 record, got %d", len(got))
	}
	got, _, _ = l.read(0, 65)
	if len(got) != 2 {
		t.Fatalf("maxBytes=65 should fit 2 records, got %d", len(got))
	}
}

// Even if the first record alone is bigger than maxBytes, return it, or a consumer would be stuck forever.
func TestReadAlwaysReturnsOneRecord(t *testing.T) {
	var l memLog
	l.append(recs("this record is much bigger than the limit"))
	got, _, _ := l.read(0, 1)
	if len(got) != 1 {
		t.Fatalf("got %d records, want 1", len(got))
	}
}

// Run with -race. Without the mutex this fails.
func TestConcurrentAppendRead(t *testing.T) {
	var l memLog
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(2)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				l.append(recs(fmt.Sprintf("%d-%d", w, i)))
			}
		}(w)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				l.read(0, 1<<20)
			}
		}()
	}
	wg.Wait()
	got, hw, _ := l.read(0, 1<<30)
	if hw != 1600 || len(got) != 1600 {
		t.Fatalf("hw=%d n=%d, want 1600", hw, len(got))
	}
	for i, r := range got {
		if r.Offset != uint64(i) {
			t.Fatalf("offset gap at %d: got %d", i, r.Offset)
		}
	}
}
