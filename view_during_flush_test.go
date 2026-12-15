package yogadb

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
)

// TestView_ScansThroughFlush opens Views, back to back as unified_bench's
// prefix_scan does, while a background flush installs a large memtable
// and point reads keep the read stripes busy. A View no longer keeps the
// flusher out (MVCC.md, step 3c): it opens without waiting, installs run
// while it scans, and its scan still gives exactly its snapshot: every key,
// once, in order, at its value (each key's value is its own name, so a
// row read from the wrong place shows).
//
// Before step 3c a View waited for the group being installed, and the
// flusher yielded to it; this replaces the test of that wait.
func TestView_ScansThroughFlush(t *testing.T) {
	// Random keys spread among existing ones (batch_random), and
	// ascending keys past the last (batch_write), whose groups are full
	// intervals.
	for _, appended := range []bool{false, true} {
		t.Run(fmt.Sprintf("appended=%v", appended), func(t *testing.T) {
			viewScansThroughFlush(t, appended)
		})
	}
}

func viewScansThroughFlush(t *testing.T, appended bool) {
	cfg := &Config{DisableBackgroundFlush: true}
	db, _ := openTestDB(t, cfg)
	rng := rand.New(rand.NewSource(1))
	const base, more = 100_000, 100_000
	keys := map[string]bool{}
	put := func(n int, key func(i int) string) {
		for i := 0; i < n; i += 1000 {
			b := db.sess().NewBatch()
			for j := i; j < min(n, i+1000); j++ {
				k := key(j)
				keys[k] = true
				panicOn(b.Set(k, []byte(k), 0))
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
	want := len(keys)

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
			_, _, _, _, err := db.sess().Get(fmt.Sprintf("%016x", uint64(r.Intn(base))*10))
			panicOn(err)
		}
	}()

	y0 := db.flushYields.Load()
	// Several Views at once, so that enough of them overlap the install.
	var views, through atomic.Int64
	var failMu sync.Mutex
	var failed error
	var vwg sync.WaitGroup
	for range 4 {
		vwg.Add(1)
		go func() {
			defer vwg.Done()
			for !done.Load() {
				g0 := db.flushGroups.Load()
				err := db.sess().View(func(ro *ReadOnlyTx) error {
					n, last := 0, ""
					var bad error
					ro.Ascend("", func(k string, v []byte, _ uint64, _ HLC) bool {
						if k <= last || string(v) != k || !keys[k] {
							bad = fmt.Errorf("row %d: key %q value %q after %q", n, k, v, last)
							return false
						}
						last = k
						n++
						return true
					})
					if bad != nil {
						return bad
					}
					if n != want {
						return fmt.Errorf("a View scanned %d keys, want %d", n, want)
					}
					return nil
				})
				views.Add(1)
				if db.flushGroups.Load() != g0 {
					through.Add(1)
				}
				if err != nil {
					failMu.Lock()
					failed = err
					failMu.Unlock()
					return
				}
			}
		}()
	}
	vwg.Wait()
	wg.Wait()
	if failed != nil {
		t.Fatal(failed)
	}
	if y := db.flushYields.Load() - y0; y != 0 {
		t.Fatalf("the flusher yielded to Views %d times; a View no longer waits for it", y)
	}
	t.Logf("%d Views, %d of them scanned while groups were installed", views.Load(), through.Load())
	if through.Load() < 3 {
		t.Fatalf("only %d of %d Views scanned while the flush installed; the test needs more", through.Load(), views.Load())
	}
}
