package yogadb

import (
	"fmt"
	"math/rand"
	"runtime"
	"testing"
	"time"
)

// flushAllocPerKey loads base keys and flushes them, then puts more
// keys and measures what flushing those allocates per key. The new keys
// are random ones spread among the existing ones (as unified_bench's
// batch_random puts them) if !appended, else ascending ones past the
// last (as its batch_write does). The flush worker runs while readers
// scan, so what it allocates shows up as their B/op and as heap growth.
//
// If chunked, the measured flush is the background worker's: the
// memtable is rotated (before measuring) and installed in many chunks.
func flushAllocPerKey(t *testing.T, base, more int, appended, chunked bool) (bytesPerKey, allocsPerKey float64) {
	// No background flusher: the flush measured below is this test's
	// own. A tick (every 5s) that fell between the writes and the
	// measurement, as it does under -race on a busy machine, flushed the
	// memtable first: "cannot rotate", or a Sync with nothing to measure.
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	rng := rand.New(rand.NewSource(1))
	put := func(n int, key func(i int) string) {
		for i := 0; i < n; i += 1000 {
			b := db.sess().NewBatch()
			for j := i; j < min(n, i+1000); j++ {
				panicOn(b.Set(key(j), repeatTail64(rng, bigLen(256)), 0))
			}
			_, err := b.Commit(false)
			panicOn(err)
		}
	}
	put(base, func(i int) string { return fmt.Sprintf("%016x", uint64(i)*10) })
	panicOn(db.sess().Sync())
	if appended {
		put(more, func(i int) string { return fmt.Sprintf("%016x", uint64(base+i)*10) })
	} else {
		put(more, func(i int) string { return fmt.Sprintf("%016x", uint64(rng.Intn(base*10))) })
	}

	var a, b runtime.MemStats
	if chunked {
		db.topMutRW.Lock()
		if !db.canRotateXLocked() {
			db.topMutRW.Unlock()
			t.Fatalf("cannot rotate")
		}
		panicOn(db.rotateXLocked())
		runtime.GC()
		runtime.ReadMemStats(&a)
		chunks := 0
		for {
			chunks++
			// A chunk ends at a group boundary once its budget is
			// spent, so a tiny budget gives a chunk per group.
			done, err := db.flushMemtableChunk(db.frozen, true, time.Nanosecond)
			panicOn(err)
			if done {
				break
			}
		}
		panicOn(db.finishFrozenFlushXLocked())
		runtime.ReadMemStats(&b)
		db.topMutRW.Unlock()
		if chunks < 10 {
			t.Fatalf("flushed in %d chunks; the test needs many", chunks)
		}
	} else {
		runtime.GC()
		runtime.ReadMemStats(&a)
		panicOn(db.sess().Sync())
		runtime.ReadMemStats(&b)
	}
	bytesPerKey = float64(b.TotalAlloc-a.TotalAlloc) / float64(more)
	allocsPerKey = float64(b.Mallocs-a.Mallocs) / float64(more)
	return
}

// TestFlush_AllocationsPerKey: flushing a memtable into an existing
// database allocates for the intervals it merges, splits and appends
// (~250B and well under one allocation per key), not a page per
// interval it measures or writes, a snapshot copy per split, a heap
// VPtr per VLOG value it encodes (~770B and 9 allocations per key), or
// a fresh, regrown group buffer per chunk the flush worker runs.
func TestFlush_AllocationsPerKey(t *testing.T) {
	for _, appended := range []bool{false, true} {
		for _, chunked := range []bool{false, true} {
			bpk, apk := flushAllocPerKey(t, 100_000, 50_000, appended, chunked)
			t.Logf("flush (appended %v, chunked %v): %.0f B/key, %.2f allocs/key", appended, chunked, bpk, apk)
			if bpk > 400 || apk > 1 {
				t.Fatalf("flush (appended %v, chunked %v) allocated %.0f B and %.2f allocs per key, want <= 400 B and <= 1",
					appended, chunked, bpk, apk)
			}
		}
	}
}
