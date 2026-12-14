package yogadb

import "testing"

// TestGetDoesNotReadRolledBackWrite: a Get never returns what a WriteTx
// wrote and rolled back.
//
// A Get loads the memtables, and takes its snapshot afterwards (getFastIn:
// db.mset.Load, then memGetIn; a View takes its snapshot first). Rollback
// swaps the transaction's memtable for an empty one and leaves the
// transaction's versions in the old one: "whoever loaded it reads it
// intact, and finds nothing in it at its snapshot". True of a snapshot
// taken before the swap. But ending the transaction raises the watermark
// to the clock, above those versions, and a Get that loaded the old
// memtable before the swap and took its snapshot after that found them at
// or below its snapshot: it returned a value that was never committed.
//
// The Get's two steps are done here as getFastIn does them, with the
// Rollback between them.
func TestGetDoesNotReadRolledBackWrite(t *testing.T) {
	for _, cached := range []bool{false, true} {
		name := "snapshot"
		if cached {
			// Another Get on the same stripe has left it a watermark
			// taken after the Rollback: this one takes no snapshot.
			name = "cached-watermark"
		}
		t.Run(name, func(t *testing.T) {
			db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
			_, err := db.Put("k", []byte("old"), 0)
			panicOn(err)
			panicOn(db.Sync())

			tx, err := db.BeginUpdate()
			panicOn(err)
			if !tx.shared {
				t.Fatalf("this test needs a transaction that runs with readers going on")
			}
			_, err = tx.Put("k", []byte("dirty"), 0)
			panicOn(err)
			_, err = tx.Put("k2", []byte("dirty2"), 0)
			panicOn(err)

			// A Get registers and loads the memtables ...
			const stripe = 0
			e := db.mvcc.register(stripe)
			ms := db.mset.Load()
			// ... the transaction rolls back ...
			panicOn(tx.Rollback())
			if cached {
				rs := &db.topMutRW.stripes[stripe]
				rs.vis.Store(int64(db.visibleHLC()))
			}
			// ... and the Get reads the memtables it loaded.
			for _, k := range []string{"k", "k2"} {
				if kv, ok := db.memGetIn(k, stripe, ms.mt, ms.frozen); ok {
					t.Errorf("a Get that loaded the memtables before a Rollback read %q = %q in them: a value that was rolled back", k, kv.Value)
				}
			}
			db.mvcc.unregister(stripe, e)

			if v, ok, _, _, _ := db.Get("k"); !ok || string(v) != "old" {
				t.Errorf("k after Rollback: %q %v, want old", v, ok)
			}
			if v, ok, _, _, _ := db.Get("k2"); ok {
				t.Errorf("k2 after Rollback: %q, want none", v)
			}
		})
	}
}
