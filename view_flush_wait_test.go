package yogadb

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
)

// TestView_WaitsForAtMostOneFlushGroup opens Views, back to back as
// unified_bench's prefix_scan does, while a background flush installs a
// large memtable and point reads keep the read stripes busy (so the
// flusher also pauses between chunks for them). A View waiting for
// flushMu should get it as soon as the flusher finishes the group it is
// installing: not after the rest of a 500us chunk, a reader pause, and
// another chunk, which cost each View ~1.5ms and the benchmark's
// prefix scans 35x their speed.
//
// It counts flush groups installed while each View waited rather than
// timing the wait, so a busy machine cannot fail it.
func TestView_WaitsForAtMostOneFlushGroup(t *testing.T) {
	cfg := &Config{DisableBackgroundFlush: true}
	db, _ := openTestDB(t, cfg)
	rng := rand.New(rand.NewSource(1))
	const base, more = 100_000, 100_000
	put := func(n int, key func(i int) string) {
		for i := 0; i < n; i += 1000 {
			b := db.NewBatch()
			for j := i; j < min(n, i+1000); j++ {
				panicOn(b.Set(key(j), repeatTail64(rng, 256), 0))
			}
			_, err := b.Commit(false)
			panicOn(err)
		}
	}
	put(base, func(i int) string { return fmt.Sprintf("%016x", uint64(i)*10) })
	panicOn(db.Sync())
	put(more, func(i int) string { return fmt.Sprintf("%016x", uint64(rng.Intn(base*10))) })

	var done atomic.Bool
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { // the flush worker's job, run here so the test owns it
		defer wg.Done()
		defer done.Store(true)
		panicOn(db.doFlush())
	}()
	go func() { // point reads, which the flusher pauses for
		defer wg.Done()
		r := rand.New(rand.NewSource(2))
		for !done.Load() {
			_, _, _, _, err := db.Get(fmt.Sprintf("%016x", uint64(r.Intn(base))*10))
			panicOn(err)
		}
	}()

	var waited []int64
	for !done.Load() {
		g0, y0 := db.flushGroups.Load(), db.flushYields.Load()
		ro := db.BeginView()
		g1, y1 := db.flushGroups.Load(), db.flushYields.Load()
		ro.Close()
		if y1 != y0 { // the flusher let this View in between its chunks
			waited = append(waited, g1-g0)
		}
	}
	wg.Wait()
	if len(waited) < 20 {
		t.Fatalf("only %d Views waited for the flush; the test needs many", len(waited))
	}
	sort.Slice(waited, func(i, j int) bool { return waited[i] < waited[j] })
	med, p90 := waited[len(waited)/2], waited[len(waited)*9/10]
	t.Logf("%d Views waited for the flush; flush groups installed while one waited: median %d, p90 %d, max %d",
		len(waited), med, p90, waited[len(waited)-1])
	// The group in progress when the View arrives, and one more that
	// may start between our count and the View announcing itself.
	if p90 > 2 {
		t.Fatalf("a waiting View sat through %d flush groups (p90; median %d), want <= 2", p90, med)
	}
}
