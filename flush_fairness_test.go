package yogadb

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// flushFairnessDB returns a db whose memtable holds n unflushed keys, and
// the keys.
func flushFairnessDB(t *testing.T, n int) (*FlexDB, []string) {
	fs, dir := newTestFS(t)
	db, err := OpenFlexDB(dir, &Config{FS: fs, DisableBackgroundFlush: true, OmitMemWalFsync: true})
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()
	keys := make([]string, n)
	val := make([]byte, 32)
	for i := range keys {
		// spread over the key space, so the flush writes every page
		keys[i] = fmt.Sprintf("k%016x", uint64(i)*0x9E3779B97F4A7C15)
		if _, err := db.Put(keys[i], val, 0); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	return db, keys
}

// A background flush of a large memtable takes seconds. It holds readers
// out only a chunk at a time, so that they do not have to wait for all of
// it; but that is no use if the flusher takes its next chunk before the
// readers it let go have run. Scans right after a load did 500 to 1,200
// Finds a second for as long as the flush ran, where they do a million.
// Readers must keep a fair share of the time while a flush runs.
func TestFlushFairness_ReadersRunDuringFlush(t *testing.T) {
	const n = 400000
	ops := map[string]func(db *FlexDB, keys []string, i int, at *string){
		"ordered Find": func(db *FlexDB, keys []string, i int, at *string) {
			kvc, _, err := db.Find(GT, *at)
			panicOn(err)
			if kvc == nil {
				*at = ""
				return
			}
			*at = kvc.Key
			kvc.Close()
		},
		"Get": func(db *FlexDB, keys []string, i int, at *string) {
			_, found, _, _, err := db.Get(keys[(i*7919)%len(keys)])
			panicOn(err)
			if !found {
				panic("Get: key not found")
			}
		},
	}
	for name, op := range ops {
		t.Run(name, func(t *testing.T) {
			db, keys := flushFairnessDB(t, n)
			defer db.Close()

			// the reader's rate with no flush running
			at := ""
			op(db, keys, 0, &at) // the first ordered read puts the memtable in order
			const warm = 100 * time.Millisecond
			alone := 0
			for t0 := time.Now(); time.Since(t0) < warm; alone++ {
				op(db, keys, alone, &at)
			}
			aloneRate := float64(alone) / warm.Seconds()

			// and with one
			var stop atomic.Bool
			var during int64
			var wg sync.WaitGroup
			wg.Add(1)
			started := make(chan struct{})
			go func() {
				defer wg.Done()
				close(started)
				i := 0
				for ; !stop.Load(); i++ {
					op(db, keys, i, &at)
				}
				atomic.StoreInt64(&during, int64(i))
			}()
			<-started
			t0 := time.Now()
			panicOn(db.doFlush())
			took := time.Since(t0)
			stop.Store(true)
			wg.Wait()
			if db.frozen != nil {
				t.Fatalf("the flush did not finish")
			}
			duringRate := float64(atomic.LoadInt64(&during)) / took.Seconds()
			t.Logf("%s: %.0f/s alone, %.0f/s during a flush of %d keys that took %v", name, aloneRate, duringRate, n, took.Round(time.Millisecond))
			if duringRate < aloneRate/10 {
				t.Fatalf("%s: %.0f/s during a background flush, %.0f/s without one: readers got %.2f%% of their rate, want at least 10%%",
					name, duringRate, aloneRate, 100*duringRate/aloneRate)
			}
		})
	}
}
