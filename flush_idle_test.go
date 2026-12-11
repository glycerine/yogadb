package yogadb

import (
	"fmt"
	"testing"
	"time"
)

// TestFlush_StartsWhenWritesGoQuiet: the background flush runs soon
// after writes stop, not up to BackgroundFlushInterval (5s) later. Left
// in the memtable, the writes slow every scan, which merges the memtable
// in, and the flush that comes later runs while readers want the
// database (unified_bench: batch_write, then reads and scans).
func TestFlush_StartsWhenWritesGoQuiet(t *testing.T) {
	db, _ := openTestDB(t, nil) // the default 5s BackgroundFlushInterval
	if db.cfg.BackgroundFlushInterval < 5*time.Second {
		t.Fatalf("test assumes a 5s BackgroundFlushInterval, have %v", db.cfg.BackgroundFlushInterval)
	}
	start := time.Now()
	b := db.NewBatch()
	for i := 0; i < 10_000; i++ {
		panicOn(b.Set(fmt.Sprintf("k%08d", i), []byte("v"), 0))
	}
	_, err := b.Commit(false)
	panicOn(err)

	// Well under the 5s interval, and well over the quiet period.
	deadline := start.Add(2 * time.Second)
	for time.Now().Before(deadline) {
		db.topMutRW.Lock()
		flushed := db.memEmpty()
		db.topMutRW.Unlock()
		if flushed {
			t.Logf("memtable flushed %v after the writes", time.Since(start))
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("memtable still not flushed %v after the writes stopped", time.Since(start))
}
