package yogadb

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// TestColdReadsNotBlockedByFlusher: after a reopen, with the interval
// cache cold, a Get and a View's scan of intervals never read since the
// open return while the flusher holds every read stripe.
func TestColdReadsNotBlockedByFlusher(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OmitMemWalFsync: true, DisableBackgroundFlush: true, CacheMB: 1}
	db, err := OpenFlexDB(dir, cfg)
	panicOn(err)
	db.AllowReads()
	const n = 200000
	key := func(i int) string { return fmt.Sprintf("k%06d", i) }
	b := db.sess().NewBatch()
	for i := 0; i < n; i++ {
		panicOn(b.Set(key(i), []byte(key(i)+"-0123456789-0123456789-0123456789"), 0))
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
	cached0 := checkIntervalViews(t, db)
	// The intervals not cached are located (their pages read with no
	// lock), and the reads below land on some of them.
	located, neither := 0, 0
	var cold []string // keys of located intervals
	db.ridxPub.Load().ix.Scan(func(it ridxItem) bool {
		if it.a.loadFce() == nil {
			if it.a.loc.Load() != nil {
				located++
				cold = append(cold, it.key)
			} else if it.a.psize > 0 {
				neither++
			}
		}
		return true
	})
	var misses atomic.Int64
	db.testHookLowerMiss = func() { misses.Add(1) }
	L := &db.topMutRW
	try := func(what string, f func() error) {
		t.Helper()
		L.lockFlush()
		L.sweepR()
		done := make(chan error, 1)
		go func() { done <- f() }()
		var err error
		ok := false
		select {
		case err = <-done:
			ok = true
		case <-time.After(3 * time.Second):
		}
		L.unsweepR()
		L.unlockFlush()
		if !ok {
			<-done
			t.Fatalf("%s waited for the flusher's sweep", what)
		}
		panicOn(err)
	}
	if len(cold) < 2 {
		t.Fatalf("only %d intervals not cached", len(cold))
	}
	try("a cold Get", func() error {
		k := cold[len(cold)/2]
		v, found, _, _, err := db.sess().Get(k)
		if err == nil && (!found || string(v) != k+"-0123456789-0123456789-0123456789") {
			err = fmt.Errorf("Get %q: %q %v", k, v, found)
		}
		return err
	})
	try("a cold scan", func() error {
		tx := must(db.sess().BeginView())
		defer tx.Close()
		it := tx.NewIter()
		defer it.Close()
		var i0 int
		fmt.Sscanf(cold[len(cold)/4], "k%06d", &i0)
		i := i0
		for it.Seek(key(i)); it.Valid() && i < i0+3000; it.Next() {
			if it.Key() != key(i) {
				return fmt.Errorf("scan: %q, want %q", it.Key(), key(i))
			}
			i++
		}
		return nil
	})
	t.Logf("cached at open %d, located %d, neither %d; cold Gets %d; stripe reads %d", cached0, located, neither, misses.Load(), db.stripeReads.Load())
	if neither != 0 || misses.Load() == 0 || db.stripeReads.Load() != 0 {
		t.Fatalf("not every read was lock-free")
	}
}
