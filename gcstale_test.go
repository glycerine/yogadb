package yogadb

import (
	"fmt"
	"testing"
)

// TestLocationsAfterGC: a FlexSpace GC makes every published page
// location stale (gcGen). The writer's publish after it locates them
// again, so cold Gets after it take no stripe; before, every cold read
// after one GC took a stripe until its interval was evicted once more.
func TestLocationsAfterGC(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OmitMemWalFsync: true, DisableBackgroundFlush: true, CacheMB: 1}
	db, err := OpenFlexDB(dir, cfg)
	panicOn(err)
	db.AllowReads()
	const n = 200000
	key := func(i int) string { return fmt.Sprintf("k%06d", i) }
	val := func(i int) string { return key(i) + "-0123456789-0123456789-0123456789" }
	b := db.sess().NewBatch()
	for i := 0; i < n; i++ {
		panicOn(b.Set(key(i), []byte(val(i)), 0))
	}
	_, err = b.Commit(false)
	panicOn(err)
	b.Close()
	panicOn(db.sess().Sync())
	db.Close()

	db, err = OpenFlexDB(dir, cfg)
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	get := func(i int) {
		t.Helper()
		v, found, _, _, err := db.sess().Get(key(i))
		panicOn(err)
		if !found || string(v) != val(i) {
			t.Fatalf("Get %s = %q %v", key(i), v, found)
		}
	}
	// A GC, as the lower layer's writer runs one: in a sweep, gcGen bumped
	// before anything moves; the sweep's end publishes.
	L := &db.topMutRW
	L.lockFlush()
	L.sweepR()
	db.ff.gcGen.Add(1)
	L.unsweepR()
	L.unlockFlush()
	s0 := db.stripeReads.Load()
	for i := 7; i < n; i += 97 {
		get(i)
	}
	if s := db.stripeReads.Load() - s0; s != 0 {
		t.Fatalf("after a GC: %d Gets read under a stripe, want 0", s)
	}
}
