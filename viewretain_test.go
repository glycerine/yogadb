package yogadb

import (
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

// TestPublishDropsOldRows: once an interval-cache entry publishes rows in
// a new array, the old array is garbage when no reader holds it: the
// headers publish fills must not keep it live (a split's right side, and
// every insert that reallocates, would otherwise pin the array before).
func TestPublishDropsOldRows(t *testing.T) {
	var freed atomic.Bool
	fce := &intervalCacheEntry{}
	func() {
		old := make([]KV, 64)
		runtime.SetFinalizer(&old[0], func(*KV) { freed.Store(true) })
		fce.kvs, fce.count = old, len(old)
		fce.publish()
	}()
	// A cold interval may never get another publish after the split.
	fce.kvs = make([]KV, 32)
	fce.count = len(fce.kvs)
	fce.publish()
	for i := 0; i < 20 && !freed.Load(); i++ {
		runtime.GC()
		time.Sleep(10 * time.Millisecond)
	}
	runtime.KeepAlive(fce)
	if !freed.Load() {
		t.Fatalf("the first rows array is still live after its replacement was published")
	}
}

// TestViewNeverTorn: readers of an entry's view, while a writer publishes
// arrays of many lengths as fast as it can, always get a pointer and a
// length of the same publish: every row of an array of n rows holds n.
func TestViewNeverTorn(t *testing.T) {
	fce := &intervalCacheEntry{}
	var stop atomic.Bool
	var reads atomic.Int64
	done := make(chan string, 4)
	for r := 0; r < 4; r++ {
		go func() {
			for !stop.Load() {
				v, ok := fce.view()
				if !ok {
					continue
				}
				reads.Add(1)
				for i := range v {
					if v[i].Hlc != HLC(len(v)) {
						done <- fmt.Sprintf("view of %d rows has row %d from an array of %d", len(v), i, v[i].Hlc)
						return
					}
				}
			}
			done <- ""
		}()
	}
	for i := 0; i < 200000; i++ {
		n := 1 + i%37
		kvs := make([]KV, n+i%5) // spare capacity, as an append leaves
		for j := range kvs {
			kvs[j].Hlc = HLC(n)
		}
		fce.kvs, fce.count = kvs, n
		fce.publish()
	}
	stop.Store(true)
	for r := 0; r < 4; r++ {
		if msg := <-done; msg != "" {
			t.Fatal(msg)
		}
	}
	if reads.Load() == 0 {
		t.Fatal("no reads")
	}
}
