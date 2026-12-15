package yogadb

import (
	"fmt"
	"testing"
	"time"
)

// TestViewOpensWhileWritersWait: a View opens during a WriteTx, also when
// writers are waiting for that transaction to end.
//
// A WriteTx stops the writers for its whole length (it holds writeMu and
// the write-stripe sweep); readers go on (MVCC.md, section 4.3). A Put
// that waited for a write stripe, and an operation that waited for
// writeMu (a Batch commit, LenExact, an ordered Find), held the turnstile
// viewTurn while it waited: rule T1 of NEW_LOCKING.md, from when a view
// group stopped the writers, so that the group would drain and the
// writers run. A View passes the turnstile to open. So from the moment
// one writer waited for the transaction, no View opened until the
// transaction ended, however long it ran. With no writer waiting a View
// opened at once, which is all that TestUpdateDoesNotStopReaders tries.
func TestViewOpensWhileWritersWait(t *testing.T) {
	const wait = 3 * time.Second
	waiters := []struct {
		name string
		f    func(db *FlexDB) error
	}{
		{"Put", func(db *FlexDB) error {
			_, err := db.sess().Put("w1", []byte("v"), 0)
			return err
		}},
		{"Delete", func(db *FlexDB) error { return db.sess().Delete("k001") }},
		{"Batch", func(db *FlexDB) error {
			b := db.sess().NewBatch()
			defer b.Close()
			if err := b.Set("w2", []byte("v"), 0); err != nil {
				return err
			}
			_, err := b.Commit(false)
			return err
		}},
		{"LenExact", func(db *FlexDB) error {
			must(db.sess().LenExact())
			return nil
		}},
	}
	for _, w := range waiters {
		t.Run(w.name, func(t *testing.T) {
			db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
			for i := 0; i < 100; i++ {
				if _, err := db.sess().Put(fmt.Sprintf("k%03d", i), []byte("old"), 0); err != nil {
					t.Fatalf("Put: %v", err)
				}
			}
			if err := db.sess().Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			tx, err := db.sess().BeginUpdate()
			if err != nil {
				t.Fatalf("BeginUpdate: %v", err)
			}
			ended := false
			end := func() {
				if !ended {
					ended = true
					if err := tx.Commit(); err != nil {
						t.Errorf("Commit: %v", err)
					}
				}
			}
			defer end()
			if !tx.shared {
				t.Fatalf("this test needs a transaction that runs with readers going on")
			}
			if _, err := tx.Put("k007", []byte("new"), 0); err != nil {
				t.Fatalf("tx.Put: %v", err)
			}

			// The writer: it waits for the transaction, as it must.
			wdone := make(chan error, 1)
			go func() { wdone <- w.f(db) }()
			select {
			case err := <-wdone:
				t.Fatalf("%s did not wait for the WriteTx (err=%v)", w.name, err)
			case <-time.After(50 * time.Millisecond):
			}

			// The readers: none of them waits for it.
			vdone := make(chan error, 1)
			go func() {
				vdone <- db.sess().View(func(ro *ReadOnlyTx) error {
					v, found, _, _, err := ro.Get("k007")
					if err != nil || !found || string(v) != "old" {
						return fmt.Errorf("the View reads k007=%q found=%v err=%v, want old", v, found, err)
					}
					return nil
				})
			}()
			select {
			case err := <-vdone:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(wait):
				end() // lets it through, so that the test ends
				<-vdone
				<-wdone
				t.Fatalf("a View waited %v to open, until the WriteTx ended: a waiting %s held the turnstile", wait, w.name)
			}
			if v, found, _, _, err := db.sess().Get("k007"); err != nil || !found || string(v) != "old" {
				t.Fatalf("Get reads k007=%q found=%v err=%v, want old", v, found, err)
			}
			select {
			case err := <-wdone:
				t.Fatalf("%s did not wait for the WriteTx (err=%v)", w.name, err)
			default:
			}
			end()
			select {
			case err := <-wdone:
				if err != nil {
					t.Fatalf("%s: %v", w.name, err)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("%s never returned after the WriteTx ended", w.name)
			}
		})
	}
}
