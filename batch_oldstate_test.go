package yogadb

import (
	"bytes"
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
		b := db.sess().NewBatch()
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
	panicOn(db.sess().Sync())
	checkCounts(t, db, "flushed")
	// Some deleted, flushed.
	for i := 0; i < n; i += 9 {
		panicOn(db.sess().Delete(key(i)))
	}
	panicOn(db.sess().Sync())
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
	panicOn(db.sess().Sync())
	checkCounts(t, db, "after sync")
}

// A batch larger than a memtable is flushed partway through. The old state
// of each large-valued key was looked up once, before any insert, and used
// after that flush too: a new key that came before the flush and again
// after it was found in no memtable, had "not there" as its looked-up
// state, and was counted as new a second time. The next flush took the
// extra count off only if its memtable had some other key deferred;
// otherwise LenExact was one high until the database was reopened.
//
// Measured with a real batch of 10,956,554 keys (1GB of memtable), the
// key first and last: LenExact 10,956,555 after Commit and after Sync,
// 10,956,554 after reopen. Here the memtable's size is set to just under
// its cap by hand, to have the flush without the gigabyte.
func TestBatchLargeKeyTwiceAroundInlineFlush(t *testing.T) {
	fs, dir := newTestFS(t)
	cfg := &Config{FS: fs, DisableBackgroundFlush: true, OmitMemWalFsync: true}
	db, err := OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	db.AllowReads()
	lenExact := func(d *FlexDB) (n int64) {
		if err := d.sess().View(func(ro *ReadOnlyTx) error { n = ro.LenExact(); return nil }); err != nil {
			t.Fatal(err)
		}
		return
	}
	big := bytes.Repeat([]byte("large-value-"), 20) // over vlogInlineThreshold
	small := []byte("small")

	db.mt.size.Store(memtableCap - 64) // as if full, bar one entry
	b := db.sess().NewBatch()
	sets := []struct {
		k string
		v []byte
	}{{"dup", big}, {"a", small}, {"b", big}, {"c", small}, {"dup", big}}
	for _, s := range sets {
		if err := b.Set(s.k, s.v, 0); err != nil {
			t.Fatal(err)
		}
	}
	seq0 := db.flushSeq
	if _, err := b.Commit(false); err != nil {
		t.Fatal(err)
	}
	b.Close()
	if n := db.flushSeq - seq0; n != 1 {
		t.Fatalf("%d flushes inside the batch, want 1: the test does not have its flush between the two copies", n)
	}
	const want = 4
	if got := lenExact(db); got != want {
		t.Errorf("after Commit: LenExact = %d, want %d", got, want)
	}
	if err := db.sess().Sync(); err != nil {
		t.Fatal(err)
	}
	if got := lenExact(db); got != want {
		t.Errorf("after Sync: LenExact = %d, want %d", got, want)
	}
	v, found, _, _, err := db.sess().Get("dup")
	if err != nil || !found || !bytes.Equal(v, big) {
		t.Errorf("Get(dup): found=%v err=%v len=%d", found, err, len(v))
	}
	db.Close()
	db, err = OpenFlexDB(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.AllowReads()
	if got := lenExact(db); got != want {
		t.Errorf("after reopen: LenExact = %d, want %d", got, want)
	}
}
