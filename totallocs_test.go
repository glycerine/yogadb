package yogadb

import (
	"fmt"
	"sync/atomic"
	"testing"
)

// checkTotalLocs is TotalLocs.tla's TotalLoc on a database: every anchor
// in the published reader index has a cache entry, or a location good at
// its seq and the GC generation. It returns how many have neither.
func checkTotalLocs(db *FlexDB) (cached, located, neither int) {
	g := db.ff.gcGen.Load()
	db.ridxPub.Load().ix.Scan(func(it ridxItem) bool {
		a := it.a
		switch l := a.loc.Load(); {
		case a.loadFce() != nil:
			cached++
		case l != nil && l.seq == a.seq.Load() && l.gcgen == g:
			located++
		default:
			neither++
		}
		return true
	})
	return
}

// TestTotalLocs: with a cache smaller than the data, reads that install
// and evict intervals, and writes whose flushes rewrite some, every
// interval stays cached or located, with no writer run in between to
// publish locations (MVCC.md 8.2, option B; TotalLocs.tla).
func TestTotalLocs(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OmitMemWalFsync: true, DisableBackgroundFlush: true, CacheMB: 1}
	db, err := OpenFlexDB(dir, cfg)
	panicOn(err)
	db.AllowReads()
	const n = 200000
	key := func(i int) string { return fmt.Sprintf("k%06d", i) }
	val := func(i, r int) string { return fmt.Sprintf("%s-%d-0123456789-0123456789", key(i), r) }
	b := db.sess().NewBatch()
	for i := 0; i < n; i++ {
		panicOn(b.Set(key(i), []byte(val(i, 0)), 0))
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
	check := func(when string) {
		t.Helper()
		c, l, ne := checkTotalLocs(db)
		t.Logf("%s: cached %d located %d neither %d", when, c, l, ne)
		if ne != 0 {
			t.Errorf("%s: %d intervals neither cached nor located", when, ne)
		}
	}
	check("after open")
	scan := func(r int) {
		tx := must(db.sess().BeginView())
		it := tx.NewIter()
		i := 0
		for it.Seek(""); it.Valid(); it.Next() {
			i++
		}
		it.Close()
		tx.Close()
		if i != n {
			t.Fatalf("scan saw %d keys, want %d", i, n)
		}
	}
	scan(0)
	check("after a full scan")
	// Rewrite a slice of the keys, flush, and read everything again.
	for i := 0; i < n; i += 50 {
		_, err := db.sess().Put(key(i), []byte(val(i, 1)), 0)
		panicOn(err)
	}
	panicOn(db.sess().Sync())
	check("after a flush")
	for i := 0; i < n; i += 7 {
		v, ok, _, _, err := db.sess().Get(key(i))
		panicOn(err)
		r := 0
		if i%50 == 0 {
			r = 1
		}
		if !ok || string(v) != val(i, r) {
			t.Fatalf("Get %s = %q %v", key(i), v, ok)
		}
	}
	check("after Gets")
}

// evictAll evicts every evictable cache entry, as a writer's install
// would, with no publishLocs after.
func evictAll(db *FlexDB) {
	for i := range db.cache.partitions {
		p := &db.cache.partitions[i]
		p.mu.Lock()
		c := p.cap
		p.cap = 0
		for e := p.tick; e != nil; e = p.tick {
			atomic.StoreInt32(&e.access, 0)
			s := p.size
			p.calibrate()
			if p.size == s {
				break
			}
		}
		p.cap = c
		p.mu.Unlock()
	}
}

// TestEvictionPublishes: an entry a reader installed from a location is
// located again the moment it is evicted, with no publish by the writer
// (MVCC.md 8.2 rule (i)); and once its page is rewritten, its old
// location is never trusted (the rewrite bumps seq).
func TestEvictionPublishes(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OmitMemWalFsync: true, DisableBackgroundFlush: true, CacheMB: 64}
	db, err := OpenFlexDB(dir, cfg)
	panicOn(err)
	db.AllowReads()
	const n = 20000
	key := func(i int) string { return fmt.Sprintf("k%06d", i) }
	val := func(i, r int) string { return fmt.Sprintf("%s-%d-0123456789", key(i), r) }
	b := db.sess().NewBatch()
	for i := 0; i < n; i++ {
		panicOn(b.Set(key(i), []byte(val(i, 0)), 0))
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
	// Empty the cache the open filled, and locate everything, as the
	// writer does at a sweep's end; then readers install every interval
	// from its location.
	evictAll(db)
	db.publishLocs()
	// Readers install every interval from its location.
	for i := 0; i < n; i++ {
		if _, ok, handled := db.lowerMiss(key(i)); handled && !ok {
			t.Fatalf("lowerMiss %s: not found", key(i))
		}
	}
	c0, _, _ := checkTotalLocs(db)
	if c0 == 0 {
		t.Fatalf("no interval cached by readers")
	}
	evictAll(db)
	c, l, ne := checkTotalLocs(db)
	t.Logf("after evicting reader-installed entries: cached %d located %d neither %d", c, l, ne)
	if ne != 0 {
		t.Errorf("%d evicted intervals neither cached nor located", ne)
	}

	// Rewrite every 10th key's page, twice: the first rewrite pads a
	// page (it grows), the second writes it in place. Before each, the
	// readers have the pages cached with their locations.
	for r := 1; r <= 2; r++ {
		for i := 0; i < n; i++ {
			_, _, _ = db.lowerMiss(key(i))
		}
		for i := 0; i < n; i += 10 {
			_, err := db.sess().Put(key(i), []byte(val(i, r)), 0)
			panicOn(err)
		}
		panicOn(db.sess().Sync())
		evictAll(db)
		if _, _, ne := checkTotalLocs(db); r == 2 && ne != 0 {
			t.Errorf("round 2: %d intervals written in place, then evicted, not located", ne)
		}
		for i := 0; i < n; i++ {
			want := 0
			if i%10 == 0 {
				want = r
			}
			kv, ok, handled := db.lowerMiss(key(i))
			if handled && (!ok || string(kv.Value) != val(i, want)) {
				t.Fatalf("round %d: lowerMiss %s after a rewrite = %q %v, want %q", r, key(i), kv.Value, ok, val(i, want))
			}
		}
		db.publishLocs()
	}
}

// TestWriterLoadsLocated: an entry the writer loads from FlexSpace (here,
// the open's), whose page is on disk, keeps the location it was read
// from, so evicting it leaves it located with no publish in between
// (TotalLocs.tla, WriterRestamps).
func TestWriterLoadsLocated(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{OmitMemWalFsync: true, DisableBackgroundFlush: true, CacheMB: 64}
	db, err := OpenFlexDB(dir, cfg)
	panicOn(err)
	db.AllowReads()
	const n = 20000
	key := func(i int) string { return fmt.Sprintf("k%06d", i) }
	val := func(i, r int) string { return fmt.Sprintf("%s-%d-0123456789", key(i), r) }
	b := db.sess().NewBatch()
	for i := 0; i < n; i++ {
		panicOn(b.Set(key(i), []byte(val(i, 0)), 0))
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
	c0, _, _ := checkTotalLocs(db)
	if c0 == 0 {
		t.Fatalf("the open cached nothing")
	}
	evictAll(db)
	if c, l, ne := checkTotalLocs(db); ne != 0 {
		t.Errorf("the open's entries, evicted: cached %d located %d neither %d", c, l, ne)
	}
	// Move every 10th page, then evict: the moved pages wait for a
	// publish (their entries kept no location), and every value reads
	// back right.
	for i := 0; i < n; i += 10 {
		_, err := db.sess().Put(key(i), []byte(val(i, 1)), 0)
		panicOn(err)
	}
	panicOn(db.sess().Sync())
	evictAll(db)
	db.publishLocs()
	if c, l, ne := checkTotalLocs(db); ne != 0 {
		t.Errorf("moved pages evicted, then a publish: cached %d located %d neither %d", c, l, ne)
	}
	for i := 0; i < n; i++ {
		want := 0
		if i%10 == 0 {
			want = 1
		}
		// The first key of each interval misses (and caches it).
		kv, ok, handled := db.lowerMiss(key(i))
		if !handled {
			kv.Value, ok, _, _, _ = db.sess().Get(key(i))
		}
		if !ok || string(kv.Value) != val(i, want) {
			t.Fatalf("%s = %q %v %v, want %q", key(i), kv.Value, ok, handled, val(i, want))
		}
	}
}
