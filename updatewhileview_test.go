package yogadb

import (
	"errors"
	"testing"
	"time"
)

// TestUpdateWhileViewOpen: an Update on another goroutine returns while a
// View stays open (the test's goroutine waits for it there), whether the
// memtable holds writes or not, so long as no older frozen memtable is
// still waiting to be installed; the View does not see what it wrote,
// and a View begun after does.
func TestUpdateWhileViewOpen(t *testing.T) {
	for _, c := range []string{"empty", "written", "frozen", "empty-abort", "written-abort", "frozen-abort"} {
		pre, abort := c, false
		if n := len(c) - len("-abort"); n > 0 && c[n:] == "-abort" {
			pre, abort = c[:n], true
		}
		t.Run(c, func(t *testing.T) {
			db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
			defer db.Close()
			switch pre {
			case "written":
				_, err := db.sess().Put("a", []byte("1"), 0)
				panicOn(err)
			case "frozen":
				_, err := db.sess().Put("a", []byte("1"), 0)
				panicOn(err)
				// Rotate the writes into the frozen memtable, uninstalled.
				L := &db.topMutRW
				L.lockFlush()
				L.flusherStopWriters()
				nm, err := db.rotatePrepare()
				panicOn(err)
				L.sweepR()
				db.rotateSwap(nm)
				L.unsweepR()
				L.flusherResumeWriters()
				L.unlockFlush()
			}
			panicOn(db.sess().View(func(ro *ReadOnlyTx) error {
				done := make(chan error, 1)
				go func() {
					done <- db.sess().Update(func(rw *WriteTx) error {
						_, err := rw.Put("k", []byte("v"), 0)
						if err == nil && abort {
							err = errAbortTx
						}
						return err
					})
				}()
				select {
				case err := <-done:
					if (err != nil) != abort || (abort && !errors.Is(err, errAbortTx)) {
						t.Errorf("Update inside a View: %v (abort %v)", err, abort)
					}
				case <-time.After(10 * time.Second):
					t.Fatalf("Update inside a View did not return in 10s")
				}
				if _, ok, _, _, _ := ro.Get("k"); ok {
					t.Errorf("the View sees k, written after it began")
				}
				return nil
			}))
			checkK := func(when string) {
				v, ok, _, _, _ := db.sess().Get("k")
				if abort && ok {
					t.Errorf("k %s a rolled-back Update: %q", when, v)
				}
				if !abort && (!ok || string(v) != "v") {
					t.Errorf("k %s the Update: %q %v", when, v, ok)
				}
			}
			checkK("after")
			if pre != "empty" {
				if v, ok, _, _, _ := db.sess().Get("a"); !ok || string(v) != "1" {
					t.Errorf("a after the Update: %q %v", v, ok)
				}
			}
			panicOn(db.sess().Sync())
			checkK("after a Sync after")
			if v, ok, _, _, _ := db.sess().Get("a"); pre != "empty" && (!ok || string(v) != "1") {
				t.Errorf("a after a Sync: %q %v", v, ok)
			}
		})
	}
}

var errAbortTx = errors.New("abort the transaction")

// TestUpdateWhileViewOpenRecovers: a transaction committed inside a View,
// beside a frozen memtable left uninstalled, is all there after a reopen
// with no Sync, and so are the frozen memtable's writes.
func TestUpdateWhileViewOpenRecovers(t *testing.T) {
	dir := t.TempDir()
	cfg := &Config{DisableBackgroundFlush: true}
	db, err := OpenFlexDB(dir, cfg)
	panicOn(err)
	db.AllowReads()
	_, err = db.sess().Put("a", []byte("1"), 0)
	panicOn(err)
	panicOn(db.sess().View(func(ro *ReadOnlyTx) error {
		// The Update is another goroutine's: inside a View of its own
		// goroutine it is refused (ErrNestedTx).
		done := make(chan error, 1)
		go func() {
			done <- db.sess().Update(func(rw *WriteTx) error {
				for _, k := range []string{"k1", "k2", "k3"} {
					if _, err := rw.Put(k, []byte("v"+k), 0); err != nil {
						return err
					}
				}
				return nil
			})
		}()
		return <-done
	}))
	if db.frozen == nil {
		t.Fatalf("no frozen memtable left beside the transaction")
	}
	db.Close()
	db, err = OpenFlexDB(dir, cfg)
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	for k, want := range map[string]string{"a": "1", "k1": "vk1", "k2": "vk2", "k3": "vk3"} {
		if v, ok, _, _, _ := db.sess().Get(k); !ok || string(v) != want {
			t.Errorf("%s after a reopen: %q %v, want %q", k, v, ok, want)
		}
	}
}

// TestUpdateWhileViewOpenBehindFlush: the background flusher rotates while a
// View is open and waits out that View in its grace period; then the
// active memtable gets writes, and an Update starts on another goroutine.
// It must return while the View stays open (GraceYield.tla): the flusher
// lets flushMu go to it, and it fails with ErrMemoryFull rather than wait
// for a View that may stay open as long as its caller likes. After the
// View, Updates work again and the flush finishes.
func TestUpdateWhileViewOpenBehindFlush(t *testing.T) {
	db, _ := openTestDB(t, &Config{BackgroundFlushInterval: time.Hour})
	defer db.Close()
	panicOn(db.sess().View(func(ro *ReadOnlyTx) error {
		_, err := db.sess().Put("a", []byte("1"), 0)
		panicOn(err)
		db.kickFlush()
		for i := 0; db.mset.Load().frozen == nil; i++ {
			if i > 1000 {
				t.Fatalf("the flusher did not rotate")
			}
			time.Sleep(time.Millisecond)
		}
		_, err = db.sess().Put("b", []byte("2"), 0)
		panicOn(err)
		done := make(chan error, 1)
		go func() {
			done <- db.sess().Update(func(rw *WriteTx) error {
				_, err := rw.Put("k", []byte("v"), 0)
				return err
			})
		}()
		select {
		case err := <-done:
			if !errors.Is(err, ErrMemoryFull) {
				t.Errorf("Update inside a View behind a flush: %v, want ErrMemoryFull", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("Update inside a View behind a flush did not return in 10s")
		}
		return nil
	}))
	panicOn(db.sess().Update(func(rw *WriteTx) error {
		_, err := rw.Put("k", []byte("v2"), 0)
		return err
	}))
	for k, want := range map[string]string{"a": "1", "b": "2", "k": "v2"} {
		if v, ok, _, _, _ := db.sess().Get(k); !ok || string(v) != want {
			t.Errorf("%s: %q %v, want %q", k, v, ok, want)
		}
	}
}
