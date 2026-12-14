package yogadb

import (
	"fmt"
	"testing"
)

// TestBatchLargeOldStates: a batch of large values counts keys exactly
// whether each key's old version is in the active memtable, only in the
// frozen one, only in FlexSpace, deleted, or nowhere; batches big enough
// for the parallel put path and small ones alike.
func TestBatchLargeOldStates(t *testing.T) {
	fs, dir := newTestFS(t)
	cfg := &Config{FS: fs, OmitMemWalFsync: true, CacheMB: 1, DisableBackgroundFlush: true}
	db, err := OpenFlexDB(dir, cfg)
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	large := func(k string, g int) []byte { return []byte(fmt.Sprintf("%s|%d|%0100d", k, g, g)) }
	key := func(i int) string { return fmt.Sprintf("key%06d", i) }
	batch := func(g int, keys []int) {
		b := db.NewBatch()
		for _, i := range keys {
			panicOn(b.Set(key(i), large(key(i), g), 0))
		}
		_, err := b.Commit(false)
		panicOn(err)
		b.Close()
	}
	span := func(lo, hi int) (ks []int) {
		for i := lo; i < hi; i++ {
			ks = append(ks, i)
		}
		return
	}
	const n = 4000
	// FlexSpace: keys [0, n).
	batch(0, span(0, n))
	panicOn(db.Sync())
	checkCounts(t, db, "flushed")
	// Some deleted, flushed.
	for i := 0; i < n; i += 9 {
		panicOn(db.Delete(key(i)))
	}
	panicOn(db.Sync())
	checkCounts(t, db, "deletes flushed")
	// Frozen: rewrite [n/2, n) and new keys [n, n+1000), then freeze part.
	batch(1, append(span(n/2, n), span(n, n+1000)...))
	frozenRotateAndInstallSome(t, db, 1)
	if db.frozen == nil {
		t.Fatalf("no frozen memtable")
	}
	checkCounts(t, db, "frozen")
	// Active: rewrite [3n/4, n+500) twice in two batches.
	batch(2, span(3*n/4, n+500))
	checkCounts(t, db, "active")
	// One batch over every state: active, frozen only, FlexSpace only,
	// deleted, and new; then a small one.
	batch(3, span(0, n+2000))
	checkCounts(t, db, "all states")
	batch(4, []int{1, n/2 + 1, n + 1, n + 3000, 9})
	checkCounts(t, db, "small batch")
	panicOn(db.Sync())
	checkCounts(t, db, "after sync")
}
