package yogadb

import (
	"fmt"
	"testing"
)

// TestSyncSwapsInGrownSpare: a Sync that leaves the active memtable empty
// and a grown memtable as the spare rotates the spare in, so the next
// writes fill arrays already grown; writes before and after survive a
// reopen.
func TestSyncSwapsInGrownSpare(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenFlexDB(dir, &Config{OmitMemWalFsync: true, DisableBackgroundFlush: true})
	panicOn(err)
	db.AllowReads()
	for i := 0; i < 20000; i++ {
		_, err := db.sess().Put(fmt.Sprintf("a%06d", i), []byte("v1"), 0)
		panicOn(err)
	}
	grown := db.mt
	panicOn(db.sess().Sync())
	if db.mt != grown {
		t.Fatalf("Sync left a fresh active memtable (cap %d), not the grown spare (cap %d)",
			db.mt.slotCap(), grown.slotCap())
	}
	if !db.mt.empty.Load() || db.frozen != nil {
		t.Fatalf("after the swap: empty %v, frozen %v", db.mt.empty.Load(), db.frozen != nil)
	}
	if ix := db.mt.shards[0].ks.ix.Load(); ix == nil || len(ix.ents) < 64 {
		t.Fatalf("the swapped-in memtable lost its index")
	}
	for i := 0; i < 20000; i += 3 {
		_, err := db.sess().Put(fmt.Sprintf("b%06d", i), []byte("v2"), 0)
		panicOn(err)
	}
	for i := 0; i < 20000; i += 101 {
		v, ok, _, _, err := db.sess().Get(fmt.Sprintf("a%06d", i))
		panicOn(err)
		if !ok || string(v) != "v1" {
			t.Fatalf("a%06d: %q %v", i, v, ok)
		}
	}
	db.Close()

	db, err = OpenFlexDB(dir, &Config{OmitMemWalFsync: true, DisableBackgroundFlush: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	for i := 0; i < 20000; i++ {
		v, ok, _, _, err := db.sess().Get(fmt.Sprintf("a%06d", i))
		panicOn(err)
		if !ok || string(v) != "v1" {
			t.Fatalf("after reopen a%06d: %q %v", i, v, ok)
		}
		if i%3 == 0 {
			v, ok, _, _, err := db.sess().Get(fmt.Sprintf("b%06d", i))
			panicOn(err)
			if !ok || string(v) != "v2" {
				t.Fatalf("after reopen b%06d: %q %v", i, v, ok)
			}
		}
	}
}
