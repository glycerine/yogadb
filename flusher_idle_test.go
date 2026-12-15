package yogadb

import (
	"fmt"
	"testing"
	"time"
)

// TestIdleFlusherLeavesViewsAlone: a flusher tick that finds nothing to
// flush does not wait for the open Views, and holds no one up.
//
// The flusher took the exclusive lock whenever it could not rotate the
// memtable, an empty one included (doFlush). dbLocks.Lock waits for the
// open view group to close, and holds the turnstile while it does, to keep
// new Views out. So with one View open and nothing to flush, the first
// tick of the flusher parked there, and until that View closed no View
// opened and no Batch committed: the default tick is every 5 seconds, and
// a View may be open for as long as its caller likes. Waiting in Lock it
// also held viewGate without a View open, which a WriteTx's begin takes
// for one (TestWriteTxRangeDeleteBelowFrozen).
func TestIdleFlusherLeavesViewsAlone(t *testing.T) {
	const wait = 3 * time.Second
	fill := func(t *testing.T, db *FlexDB) {
		for i := 0; i < 100; i++ {
			if _, err := db.sess().Put(fmt.Sprintf("k%03d", i), []byte("v"), 0); err != nil {
				t.Fatalf("Put: %v", err)
			}
		}
		if err := db.sess().Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		if db.frozen != nil || !db.mt.empty.Load() {
			t.Fatalf("after Sync: frozen=%v, active empty=%v; want nothing to flush", db.frozen != nil, db.mt.empty.Load())
		}
	}
	// within runs f, and reports whether it returned in time. If not, it
	// closes the View so that f can, and waits for it.
	within := func(ro *ReadOnlyTx, f func() error) (bool, error) {
		done := make(chan error, 1)
		go func() { done <- f() }()
		select {
		case err := <-done:
			return true, err
		case <-time.After(wait):
			ro.Close()
			return false, <-done
		}
	}

	// The tick itself, run here in the flusher's place.
	t.Run("tick", func(t *testing.T) {
		db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
		fill(t, db)
		ro := must(db.sess().BeginView())
		defer ro.Close()
		inTime, err := within(ro, db.doFlush)
		if err != nil {
			t.Fatalf("doFlush: %v", err)
		}
		if !inTime {
			t.Fatalf("a flusher tick with nothing to flush waited %v for an open View", wait)
		}
	})

	// The same while a snapshot is being taken: the tick has the
	// snapshot's root to publish, under the exclusive lock, only if
	// something was written since it last did.
	t.Run("tick-snapshot", func(t *testing.T) {
		db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
		fill(t, db)
		if _, err := db.sess().BeginSnapshot(); err != nil {
			t.Fatalf("BeginSnapshot: %v", err)
		}
		if err := db.doFlush(); err != nil { // publishes the root
			t.Fatalf("doFlush: %v", err)
		}
		ro := must(db.sess().BeginView())
		defer ro.Close()
		inTime, err := within(ro, db.doFlush)
		if err != nil {
			t.Fatalf("doFlush: %v", err)
		}
		if !inTime {
			t.Fatalf("a flusher tick during a snapshot, with nothing written since the last one, waited %v for an open View", wait)
		}
	})

	// What its wait did to everyone else, with the flusher running.
	t.Run("others", func(t *testing.T) {
		db, _ := openTestDB(t, &Config{BackgroundFlushInterval: time.Millisecond})
		fill(t, db)
		ops := []struct {
			name string
			f    func() error
		}{
			{"a second View", func() error {
				return db.sess().View(func(ro *ReadOnlyTx) error {
					_, _, _, _, err := ro.Get("k007")
					return err
				})
			}},
			{"a Batch commit", func() error {
				b := db.sess().NewBatch()
				defer b.Close()
				if err := b.Set("k007", []byte("w"), 0); err != nil {
					return err
				}
				_, err := b.Commit(false)
				return err
			}},
		}
		for _, op := range ops {
			ro := must(db.sess().BeginView())
			time.Sleep(50 * time.Millisecond) // some ticks
			inTime, err := within(ro, op.f)
			ro.Close()
			if err != nil {
				t.Fatalf("%s: %v", op.name, err)
			}
			if !inTime {
				t.Fatalf("%s waited %v, until the open View closed: an idle flusher was in its way", op.name, wait)
			}
			// Nothing to flush again for the next one.
			if err := db.sess().Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
		}
	})
}
