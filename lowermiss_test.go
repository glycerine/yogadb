package yogadb

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
)

func lowerMissDB(t *testing.T, n int) *FlexDB {
	return lowerMissDBCache(t, n, 1)
}

// lowerMissDBCache is lowerMissDB with a cache of cacheMB.
func lowerMissDBCache(t *testing.T, n int, cacheMB uint64) *FlexDB {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true, CacheMB: cacheMB})
	panicOn(err)
	db.AllowReads()
	for i := 0; i < n; i++ {
		_, err := db.sess().Put(fmt.Sprintf("k%06d0", i), []byte(fmt.Sprintf("v%d", i)), 0)
		panicOn(err)
	}
	panicOn(db.sess().Sync())
	evictAllClean(db)
	return db
}

// evictAllClean evicts every clean, unused cache entry, as calibrate
// does, and ends a sweep, which publishes the evicted pages' locations.
func evictAllClean(db *FlexDB) {
	db.lockMaint()
	for i := range db.cache.partitions {
		p := &db.cache.partitions[i]
		p.mu.Lock()
		for p.tick != nil {
			var victim *intervalCacheEntry
			fce := p.tick
			for {
				if !fce.dirty && atomic.LoadInt32(&fce.refcnt) == 0 {
					victim = fce
					break
				}
				fce = fce.next
				if fce == p.tick {
					break
				}
			}
			if victim == nil {
				break
			}
			a := victim.anchor
			p.size -= p.freeEntry(victim)
			if a != nil && a.psize > 0 {
				db.queueLoc(a)
			}
		}
		p.mu.Unlock()
	}
	db.topMutRW.Unlock()
}

// TestLowerMissReadsEvictedPages: with a small cache, the pages of
// evicted intervals are read with no lock from their published locations.
func TestLowerMissReadsEvictedPages(t *testing.T) {
	const n = 20000
	db := lowerMissDB(t, n)
	defer db.Close()
	handled := 0
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("k%06d0", i)
		kv, ok, h := db.lowerMiss(key)
		if !h {
			continue
		}
		handled++
		if !ok || kv.Key != key || string(kv.Value) != fmt.Sprintf("v%d", i) {
			t.Fatalf("lowerMiss(%s) = %q %q ok %v", key, kv.Key, kv.Value, ok)
		}
		if _, ok, _ := db.lowerMiss(key + "x"); ok {
			t.Fatalf("lowerMiss(%sx) found a key never written", key)
		}
	}
	if handled < n/2 {
		t.Fatalf("lowerMiss read %d of %d keys", handled, n)
	}
}

// TestLowerMissRacesFlushes: readers calling lowerMiss with no lock while
// a writer's flushes rewrite, split and move the pages they read. The keys
// they read were written once, before, so lowerMiss either declines or
// finds the key's one version.
func TestLowerMissRacesFlushes(t *testing.T) {
	const n = 20000
	db := lowerMissDB(t, n)
	defer db.Close()
	var stop atomic.Bool
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	var hits atomic.Int64
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(r)))
			for !stop.Load() {
				i := rng.Intn(n)
				key := fmt.Sprintf("k%06d0", i)
				kv, ok, h := db.lowerMiss(key)
				if !h {
					continue
				}
				hits.Add(1)
				if !ok || kv.Key != key || string(kv.Value) != fmt.Sprintf("v%d", i) {
					errs <- fmt.Errorf("lowerMiss(%s) = %q %q ok %v", key, kv.Key, kv.Value, ok)
					return
				}
			}
		}(r)
	}
	rng := rand.New(rand.NewSource(9))
	pad := string(make([]byte, 40))
	for round := 0; round < 30; round++ {
		for i := 0; i < 2000; i++ {
			_, err := db.sess().Put(fmt.Sprintf("k%06d%d", rng.Intn(n), 1+rng.Intn(9)), []byte("w"+pad), 0)
			panicOn(err)
		}
		panicOn(db.sess().Sync())
		if round%3 == 2 {
			evictAllClean(db)
		}
	}
	stop.Store(true)
	wg.Wait()
	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}
	t.Logf("%d lock-free page reads", hits.Load())
	if hits.Load() == 0 {
		t.Fatalf("no lock-free page reads")
	}
}

// TestLowerMissDropsRewrittenPage: a page written where a reader is
// reading, after the writer installed a cache entry for the anchor (as
// it does before it writes a page), is not kept: lowerMiss declines.
func TestLowerMissDropsRewrittenPage(t *testing.T) {
	db := lowerMissDB(t, 20000)
	defer db.Close()
	const key = "k0001000"
	a := db.ridxPub.Load().floor(key)
	loc := a.loc.Load()
	if loc == nil {
		t.Fatalf("no location published for %q", a.key)
	}
	// The page, with key's value changed to one of the same length.
	buf := make([]byte, loc.psize)
	b := buf
	for _, e := range loc.ext {
		_, err := db.ff.fdKV128blocks.ReadAt(b[:e.Len], int64(e.Poff))
		panicOn(err)
		b = b[e.Len:]
	}
	kvs, err := decodeIntervalPage(buf, loc.unsorted)
	panicOn(err)
	for i := range kvs {
		if kvs[i].Key == key {
			kvs[i].Value = []byte("w100")
		}
	}
	page := slottedPageEncode(kvs)
	if len(page) != len(buf) {
		t.Fatalf("re-encoded page is %d bytes, was %d", len(page), len(buf))
	}
	db.testHookLowerMiss = func() {
		db.testHookLowerMiss = nil
		var nh memSparseIndexTreeHandler
		db.tree.findAnchorPos(key, &nh)
		p := db.cache.getPartition(a)
		fce, err := p.getEntry(a, uint64(a.loff+nh.shift), db)
		panicOn(err)
		p.releaseEntry(fce)
		b := page
		for _, e := range loc.ext {
			_, err := db.ff.fdKV128blocks.WriteAt(b[:e.Len], int64(e.Poff))
			panicOn(err)
			b = b[e.Len:]
		}
	}
	kv, ok, handled := db.lowerMiss(key)
	if handled {
		t.Fatalf("lowerMiss kept a page rewritten while it read: %q ok %v", kv.Value, ok)
	}
}

// TestLowerMissAfterInPlaceRead: an interval read in place by a striped
// Get (never cached) gets its location published at the next sweep's end.
func TestLowerMissAfterInPlaceRead(t *testing.T) {
	db := lowerMissDB(t, 20000)
	defer db.Close()
	const key = "k0001000"
	a := db.ridxPub.Load().floor(key)
	a.loc.Store(nil)
	if _, _, h := db.lowerMiss(key); h {
		t.Fatalf("lowerMiss with no location")
	}
	L := &db.topMutRW
	s := L.lockRead()
	_, ok, _, _, err := db.getPassthrough(key, false)
	L.unlockRead(s)
	panicOn(err)
	if !ok || a.loadFce() != nil {
		t.Fatalf("striped Get: ok %v, cached %v", ok, a.loadFce() != nil)
	}
	db.lockMaint()
	db.topMutRW.Unlock()
	if _, ok, h := db.lowerMiss(key); !h || !ok {
		t.Fatalf("lowerMiss after an in-place read and a sweep: ok %v handled %v", ok, h)
	}
}

// TestLowerMissCachesWhatItReads: with room in the cache, lowerMiss caches
// the interval it read, so the next Get of it is a hit.
func TestLowerMissCachesWhatItReads(t *testing.T) {
	db := lowerMissDBCache(t, 20000, 256)
	defer db.Close()
	const key = "k0001000"
	a := db.ridxPub.Load().floor(key)
	if a.loc.Load() == nil || a.loadFce() != nil {
		t.Fatalf("not evicted and located")
	}
	if _, ok, h := db.lowerMiss(key); !h || !ok {
		t.Fatalf("lowerMiss: ok %v handled %v", ok, h)
	}
	if a.loadFce() == nil {
		t.Fatalf("lowerMiss with room in the cache did not cache the interval")
	}
	if kv, ok, h := db.lowerHit(key); !h || !ok || string(kv.Value) != "v100" {
		t.Fatalf("lowerHit after: %q ok %v handled %v", kv.Value, ok, h)
	}
}

// TestLowerMissDoesNotCacheRewrittenRows: an interval rewritten, flushed
// and evicted again between lowerMiss's read and its install must not be
// cached with the rows read before.
func TestLowerMissDoesNotCacheRewrittenRows(t *testing.T) {
	db := lowerMissDBCache(t, 20000, 256)
	defer db.Close()
	const key = "k0001000"
	db.testHookInstallRead = func() {
		db.testHookInstallRead = nil
		_, err := db.sess().Put(key, []byte("w100"), 0)
		panicOn(err)
		panicOn(db.sess().Sync())
		evictAllClean(db)
	}
	db.lowerMiss(key)
	if db.testHookInstallRead != nil {
		t.Fatalf("lowerMiss did not get to its install")
	}
	v, ok, _, _, err := db.sess().Get(key)
	panicOn(err)
	if !ok || string(v) != "w100" {
		t.Fatalf("Get after the rewrite: %q ok %v, want w100", v, ok)
	}
}
