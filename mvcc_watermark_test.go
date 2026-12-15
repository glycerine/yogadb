package yogadb

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

// The visibility watermark of MVCC.md, section 3.1: every write at or
// below db.visible is completely applied (VisibleComplete, rule V1), and a
// write returns only once the watermark has reached it (read-after-return,
// rule V4).

// TestWatermarkCoversReturnedWrites: when a Put, Delete, Merge or Batch
// commit returns, the watermark is at or above its HLC.
func TestWatermarkCoversReturnedWrites(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()

	const workers, n = 8, 400
	var wg sync.WaitGroup
	var bad atomic.Int64
	check := func(h HLC) {
		if v := db.visibleHLC(); v < h {
			bad.Add(1)
		}
	}
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < n; i++ {
				k := fmt.Sprintf("k%02d-%04d", g, i%50)
				switch i % 4 {
				case 0, 1:
					h, err := db.sess().Put(k, []byte("v"), 0)
					panicOn(err)
					check(h)
				case 2:
					// Delete and Merge return no HLC; theirs is above
					// the clock read before the call.
					c0 := db.hlc.Aload()
					if g%2 == 0 {
						panicOn(db.sess().Delete(k))
					} else {
						panicOn(db.sess().Merge(k, func(old []byte, ok bool, vt uint64) ([]byte, bool, bool, uint64) {
							return []byte("m"), true, false, 0
						}))
					}
					check(c0)
				case 3:
					b := db.sess().NewBatch()
					panicOn(b.Set(k, []byte("b1"), 0))
					panicOn(b.Set(k+"x", []byte("b2"), 0))
					iv, err := b.Commit(false)
					panicOn(err)
					check(iv.Begin)
				}
			}
		}(g)
	}
	wg.Wait()
	if b := bad.Load(); b != 0 {
		t.Fatalf("%d writes returned with the watermark below their HLC", b)
	}
	// With every writer finished, the watermark has caught up.
	c := db.hlc.Aload()
	db.publishVisible()
	if v := db.visibleHLC(); v < c {
		t.Fatalf("watermark %v behind the clock %v with no writer in flight", v, c)
	}
}

// TestWatermarkNeverPassesInFlightWrite: while a write is being applied,
// the watermark stays below its HLC, however often it is published.
func TestWatermarkNeverPassesInFlightWrite(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()

	var bad, seen atomic.Int64
	db.testHookApplied = func(h HLC) {
		seen.Add(1)
		db.publishVisible()
		if db.visibleHLC() >= h {
			bad.Add(1)
		}
	}
	stop := make(chan struct{})
	var pub sync.WaitGroup
	pub.Add(1)
	go func() {
		defer pub.Done()
		for {
			select {
			case <-stop:
				return
			default:
				db.publishVisible()
			}
		}
	}()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				_, err := db.sess().Put(fmt.Sprintf("k%d-%d", g, i%37), []byte("v"), 0)
				panicOn(err)
			}
		}(g)
	}
	wg.Wait()
	close(stop)
	pub.Wait()
	if seen.Load() == 0 {
		t.Fatal("hook never ran")
	}
	if b := bad.Load(); b != 0 {
		t.Fatalf("watermark passed %d writes still being applied", b)
	}
}
