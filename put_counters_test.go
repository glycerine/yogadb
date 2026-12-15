package yogadb

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/glycerine/vfs"
)

type countingKVFileForTest struct {
	vfs.File
	reads atomic.Int64
}

func (f *countingKVFileForTest) ReadAt(p []byte, off int64) (int, error) {
	f.reads.Add(1)
	return f.File.ReadAt(p, off)
}

// Audit finding: an online Put cost 3.3-4.3us for small AND large values.
// After a key's previous version was flushed, every Put read that key's
// FlexSpace page (a pread on a cache miss) only to keep the live-key
// counters exact. Puts must not read FlexSpace; the old-version lookups are
// deferred and resolved in key order (one page load per page) when a flush
// or an exact count needs them.
func TestPutDoesNoFlexSpaceReadsForKeyCounters(t *testing.T) {
	fs, dir := newTestFS(t)
	db, err := OpenFlexDB(dir, &Config{FS: fs, OmitMemWalFsync: true, CacheMB: 1, DisableBackgroundFlush: true})
	panicOn(err)
	defer db.Close()
	keys := generateBenchKeysNseed(300_000, 11)
	b := db.sess().NewBatch()
	for _, k := range keys {
		panicOn(b.SetBytes(k, k, 0))
	}
	_, err = b.Commit(false)
	panicOn(err)
	db.AllowReads()

	cf := &countingKVFileForTest{File: db.ff.fdKV128blocks}
	db.ff.fdKV128blocks = cf
	defer func() { db.ff.fdKV128blocks = cf.File }()

	const n = 5000
	for i := 0; i < n; i++ {
		k := string(keys[(i*7919)%len(keys)])
		switch i % 3 {
		case 0: // small overwrite
			_, err = db.sess().Put(k, []byte("v"+k), 0)
		case 1: // large overwrite
			_, err = db.sess().Put(k, []byte(fmt.Sprintf("%s|%0100d", k, i)), 0)
		case 2: // delete
			err = db.sess().Delete(k)
		}
		panicOn(err)
	}
	if r := cf.reads.Load(); r != 0 {
		t.Fatalf("%d Puts/Deletes of flushed keys did %d FlexSpace reads; want 0", n, r)
	}
	// Counters must still be exact.
	deletes := 0
	for i := 0; i < n; i++ {
		if i%3 == 2 {
			deletes++ // each deletes a distinct existing key
		}
	}
	want := int64(len(keys) - deletes)
	if got := must(db.sess().LenExact()); got != want {
		t.Fatalf("Len() = %d, want %d", got, want)
	}
}

// bruteCounts counts live keys by iterating (ground truth).
func bruteCounts(db *FlexDB) (live, big, small int64) {
	db.sess().View(func(ro *ReadOnlyTx) error {
		it := ro.NewIter()
		defer it.Close()
		for it.SeekFirst(); it.Valid(); it.Next() {
			live++
		}
		return nil
	})
	db.sess().View(func(ro *ReadOnlyTx) error {
		ro.Ascend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
			if len(value) > vlogInlineThreshold {
				big++
			} else {
				small++
			}
			return true
		})
		return nil
	})
	return
}

func checkCounts(t *testing.T, db *FlexDB, when string) {
	t.Helper()
	live, big, small := bruteCounts(db)
	if got := must(db.sess().LenExact()); got != live {
		t.Fatalf("%s: Len()=%d, brute=%d", when, got, live)
	}
	gb, gs := must2(db.sess().LenBigSmallExact())
	if gb != big || gs != small {
		t.Fatalf("%s: LenBigSmall()=(%d,%d), brute=(%d,%d)", when, gb, gs, big, small)
	}
	db.sess().View(func(ro *ReadOnlyTx) error {
		if ro.LenExact() != live {
			t.Fatalf("%s: ro.LenExact()=%d, brute=%d", when, ro.LenExact(), live)
		}
		return nil
	})
	if m := must(db.sess().MetricsSinceOpen()); m.LiveKeyCount != live {
		t.Fatalf("%s: SessionMetrics LiveKeyCount=%d, brute=%d", when, m.LiveKeyCount, live)
	}
}

// Live-key counters stay exact across every kind of state transition,
// whether or not the old version was flushed, interleaved with exact-count
// reads, flushes, a rolled-back transaction, and reopen.
func TestKeyCountersExactAcrossTransitions(t *testing.T) {
	fs, dir := newTestFS(t)
	cfg := &Config{FS: fs, OmitMemWalFsync: true, CacheMB: 1, DisableBackgroundFlush: true}
	db, err := OpenFlexDB(dir, cfg)
	panicOn(err)
	db.AllowReads()

	small := func(k string, g int) []byte { return []byte(fmt.Sprintf("s%d", g)) }
	large := func(k string, g int) []byte { return []byte(fmt.Sprintf("%s|%d|%0100d", k, g, g)) }
	const n = 3000
	key := func(i int) string { return fmt.Sprintf("key%06d", i) }
	for i := 0; i < n; i++ {
		v := small(key(i), 0)
		if i%2 == 0 {
			v = large(key(i), 0)
		}
		_, err := db.sess().Put(key(i), v, 0)
		panicOn(err)
	}
	checkCounts(t, db, "initial memtable")
	panicOn(db.sess().Sync())
	checkCounts(t, db, "after first sync")

	// Mixed transitions against flushed versions, with an exact-count read
	// halfway (resolves pending lookups) followed by more writes to the same
	// and other keys before the next flush.
	op := func(i, g int) {
		k := key(i)
		var err error
		switch (i + g) % 6 {
		case 0:
			_, err = db.sess().Put(k, small(k, g), 0) // -> small
		case 1:
			_, err = db.sess().Put(k, large(k, g), 0) // -> big
		case 2:
			err = db.sess().Delete(k) // -> tombstone
		case 3:
			err = db.sess().Delete(fmt.Sprintf("absent%06d", i)) // tombstone for never-existing key
		case 4:
			_, err = db.sess().Put(fmt.Sprintf("new%06d-%d", i, g), small(k, g), 0) // brand-new key
		case 5:
			_, err = db.sess().Put(k, nil, 0) // -> live zero-length value
		}
		panicOn(err)
	}
	for i := 0; i < n; i += 3 {
		op(i, 1)
	}
	checkCounts(t, db, "pending, before flush")
	for i := 0; i < n; i += 5 {
		op(i, 2) // revisits some keys already rewritten (now in memtable)
	}
	checkCounts(t, db, "more pending after a resolving read")
	panicOn(db.sess().Sync())
	checkCounts(t, db, "after second sync")

	// A rolled-back write transaction must leave counters unchanged.
	before := must(db.sess().LenExact())
	errRollback := errors.New("rollback")
	err = db.sess().Update(func(tx *WriteTx) error {
		for i := 1; i < n; i += 7 {
			if _, err := tx.Put(key(i), large(key(i), 9), 0); err != nil {
				return err
			}
			if i%14 == 1 {
				if err := tx.Delete(key(i + 1)); err != nil {
					return err
				}
			}
		}
		return errRollback
	})
	if !errors.Is(err, errRollback) {
		t.Fatalf("Update err = %v", err)
	}
	if got := must(db.sess().LenExact()); got != before {
		t.Fatalf("after rollback Len()=%d, want %d", got, before)
	}
	checkCounts(t, db, "after rollback")

	// Pending state at Close must be persisted exactly.
	for i := 2; i < n; i += 11 {
		op(i, 3)
	}
	db.Close()
	db, err = OpenFlexDB(dir, cfg)
	panicOn(err)
	db.AllowReads()
	checkCounts(t, db, "after reopen")
	db.Close()
}

// Concurrent exact-count readers (shared lock) while a writer defers
// lookups. Run with -race.
func TestKeyCountersConcurrentReaders(t *testing.T) {
	fs, dir := newTestFS(t)
	db, err := OpenFlexDB(dir, &Config{FS: fs, OmitMemWalFsync: true, CacheMB: 1})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	const n = 20000
	for i := 0; i < n; i++ {
		_, err := db.sess().Put(fmt.Sprintf("key%06d", i), []byte("v"), 0)
		panicOn(err)
	}
	panicOn(db.sess().Sync())
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if got := must(db.sess().LenExact()); got != n {
					t.Errorf("Len()=%d, want %d", got, n)
					return
				}
				db.sess().View(func(ro *ReadOnlyTx) error {
					if b, s := ro.LenBigSmallExact(); b+s != n {
						t.Errorf("LenBigSmall sum=%d, want %d", b+s, n)
					}
					return nil
				})
			}
		}()
	}
	for g := 0; g < 3; g++ {
		for i := 0; i < n; i++ {
			_, err := db.sess().Put(fmt.Sprintf("key%06d", i), []byte(fmt.Sprintf("v%d", g)), 0)
			panicOn(err)
		}
	}
	close(stop)
	wg.Wait()
}

// Profiling 1M overwrites showed the deferred-count resolution (a sort of
// all deferred keys plus a lookup pass, at flush) costing ~25% of Put CPU,
// while the flush merges the same keys into the same pages in key order
// anyway. A flush must apply the corrections from its own merge: no
// separate lookup pass. Covers every writer that defers: Put, Delete,
// Merge, small batches, and large-value batches whose old-state lookup
// found the FlexSpace version.
func TestFlushAppliesDeferredCountsWithoutLookupPass(t *testing.T) {
	fs, dir := newTestFS(t)
	db, err := OpenFlexDB(dir, &Config{FS: fs, OmitMemWalFsync: true, DisableBackgroundFlush: true})
	panicOn(err)
	defer db.Close()
	keys := generateBenchKeysNseed(20_000, 12)
	large := func(k []byte, gen int) []byte { return []byte(fmt.Sprintf("%s|%0100d", k, gen)) }
	b := db.sess().NewBatch()
	for i, k := range keys {
		if i%2 == 0 {
			panicOn(b.SetBytes(k, k, 0))
		} else {
			panicOn(b.SetBytes(k, large(k, 0), 0))
		}
	}
	_, err = b.Commit(false)
	panicOn(err)
	db.AllowReads()
	panicOn(db.sess().Sync())

	var lookups atomic.Int64
	testHookPendingLookup = func(n int) { lookups.Add(int64(n)) }
	defer func() { testHookPendingLookup = nil }()

	for i := 0; i < 600; i++ {
		k := string(keys[i])
		var err error
		switch i % 4 {
		case 0:
			_, err = db.sess().Put(k, []byte("s"+k), 0)
		case 1:
			_, err = db.sess().Put(k, large(keys[i], 1), 0)
		case 2:
			err = db.sess().Delete(k)
		case 3:
			err = db.sess().Merge(k, func(old []byte, exists bool, _ uint64) ([]byte, bool, bool, uint64) {
				return append([]byte("m"), old...), true, false, 0
			})
		}
		panicOn(err)
	}
	b = db.sess().NewBatch()
	for i := 600; i < 1200; i++ {
		if i%2 == 0 {
			panicOn(b.SetBytes(keys[i], []byte("b"), 0))
		} else {
			panicOn(b.SetBytes(keys[i], large(keys[i], 2), 0)) // large-value batch path
		}
	}
	b.Delete(string(keys[1200]))
	_, err = b.Commit(false)
	panicOn(err)
	panicOn(db.sess().Sync())
	if n := lookups.Load(); n != 0 {
		t.Fatalf("flush did a separate lookup pass over %d deferred keys; want corrections from the flush merge", n)
	}
	testHookPendingLookup = nil
	checkCounts(t, db, "after flush")
	if got, want := must(db.sess().LenExact()), int64(len(keys)-150-1); got != want {
		t.Fatalf("Len() = %d, want %d", got, want)
	}
}
