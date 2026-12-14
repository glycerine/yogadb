package yogadb

import (
	"fmt"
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
	b := db.NewBatch()
	for i := 0; i < n; i++ {
		panicOn(b.Set(key(i), []byte(val(i, 0)), 0))
	}
	_, err = b.Commit(false)
	panicOn(err)
	b.Close()
	panicOn(db.Sync())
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
		tx := db.BeginView()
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
		_, err := db.Put(key(i), []byte(val(i, 1)), 0)
		panicOn(err)
	}
	panicOn(db.Sync())
	check("after a flush")
	for i := 0; i < n; i += 7 {
		v, ok, _, _, err := db.Get(key(i))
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
