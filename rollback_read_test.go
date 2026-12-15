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
			_, err := db.sess().Put("k", []byte("old"), 0)
			panicOn(err)
			panicOn(db.sess().Sync())

			tx, err := db.sess().BeginUpdate()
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

			if v, ok, _, _, _ := db.sess().Get("k"); !ok || string(v) != "old" {
				t.Errorf("k after Rollback: %q %v, want old", v, ok)
			}
			if v, ok, _, _, _ := db.sess().Get("k2"); ok {
				t.Errorf("k2 after Rollback: %q, want none", v)
			}
		})
	}
}

// TestRolledBackMemtableNotReusedUnderView: the memtable a View loaded is
// not emptied and reused while the View is open.
//
// A rolled-back transaction's memtable is kept as the spare, and reused
// by a later rotation or Rollback only after a grace period begun after
// the epoch read when it was swapped out (spareDropE). An epoch of 0 also
// meant "no reader ever had this memtable, reuse it at once", and 0 is
// the epoch from Open until the first grace period. So on a database that
// had not flushed yet, the second Rollback emptied, and made the active
// memtable again, the one a View opened before the first still read.
func TestRolledBackMemtableNotReusedUnderView(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	if e := db.mvcc.epoch.Load(); e != 0 {
		t.Fatalf("epoch %d at open: this test needs a database with no grace period yet", e)
	}
	// The View is another goroutine's: a WriteTx inside a View of its own
	// goroutine is refused (ErrNestedTx).
	opened := make(chan *memtable)
	read := make(chan struct{})
	result := make(chan bool)
	go func() {
		s := db.NewSessionPerGoro()
		ro := must(s.BeginView())
		defer ro.Close()
		opened <- ro.memv.a
		<-read
		_, ok, _, _, _ := ro.Get("k")
		result <- ok
	}()
	held := <-opened
	for i := 0; i < 2; i++ {
		tx, err := db.sess().BeginUpdate()
		panicOn(err)
		if !tx.shared {
			t.Fatalf("this test needs a transaction that runs with readers going on")
		}
		_, err = tx.Put("k", []byte("dirty"), 0)
		panicOn(err)
		panicOn(tx.Rollback())
		if db.mt == held {
			t.Fatalf("after Rollback %d the active memtable is the one an open View loaded: emptied and reused under it", i+1)
		}
	}
	close(read)
	if <-result {
		t.Errorf("the View reads k, which was never committed")
	}
}
