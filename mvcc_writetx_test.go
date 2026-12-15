package yogadb

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// TestUpdateDoesNotStopReaders: while an Update's fn runs, after its
// writes, a Get returns the old value, a View opens and sees none of the
// transaction, and a Put waits. Committed, every reader sees all of it;
// rolled back, none of it, and a View open across the rollback still
// reads its snapshot (MVCC.md, section 4.3).
func TestUpdateDoesNotStopReaders(t *testing.T) {
	for _, commit := range []bool{true, false} {
		t.Run(fmt.Sprintf("commit=%v", commit), func(t *testing.T) {
			updateDoesNotStopReaders(t, commit)
		})
	}
}

func updateDoesNotStopReaders(t *testing.T, commit bool) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	const n = 100
	key := func(i int) string { return fmt.Sprintf("k%03d", i) }
	for i := 0; i < n; i++ {
		_, err := db.sess().Put(key(i), []byte("old"), 0)
		panicOn(err)
	}
	inTx, release := make(chan struct{}), make(chan struct{})
	rollback := errors.New("roll back")
	done := make(chan error, 1)
	go func() {
		done <- db.sess().Update(func(rw *WriteTx) error {
			for i := 0; i < n; i++ {
				if _, err := rw.Put(key(i), []byte("new"), 0); err != nil {
					return err
				}
			}
			if _, err := rw.Put("zz", []byte("new"), 0); err != nil {
				return err
			}
			// It reads its own writes.
			v, ok, _, _, err := rw.Get(key(7))
			if err != nil || !ok || string(v) != "new" {
				return fmt.Errorf("the transaction reads %q %v %v, want new", v, ok, err)
			}
			cnt := 0
			it := rw.NewIter()
			for it.SeekFirst(); it.Valid(); it.Next() {
				cnt++
			}
			if cnt != n+1 {
				return fmt.Errorf("the transaction's iterator saw %d keys, want %d", cnt, n+1)
			}
			close(inTx)
			<-release
			if commit {
				return nil
			}
			return rollback
		})
	}()
	select {
	case <-inTx:
	case err := <-done:
		t.Fatalf("Update ended early: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("the transaction never got going")
	}

	readOld := func(what string) {
		got := make(chan error, 1)
		go func() {
			v, ok, _, _, err := db.sess().Get(key(50))
			if err == nil && (!ok || string(v) != "old") {
				err = fmt.Errorf("%s: a Get read %q %v, want old", what, v, ok)
			}
			got <- err
		}()
		select {
		case err := <-got:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(2 * time.Second):
			close(release)
			<-done
			t.Fatalf("%s: a Get waited for a WriteTx", what)
		}
	}
	readOld("during the transaction")

	// A View open across the end of the transaction.
	viewIn, viewOut := make(chan struct{}), make(chan error, 1)
	viewGo := make(chan struct{})
	go func() {
		viewOut <- db.sess().View(func(ro *ReadOnlyTx) error {
			close(viewIn)
			<-viewGo
			cnt := 0
			var bad error
			ro.Ascend("", func(k string, v []byte, _ uint64, _ HLC) bool {
				cnt++
				if string(v) != "old" {
					bad = fmt.Errorf("a View from during the transaction saw %s=%q", k, v)
				}
				return true
			})
			if bad == nil && cnt != n {
				bad = fmt.Errorf("a View from during the transaction saw %d keys, want %d", cnt, n)
			}
			return bad
		})
	}()
	select {
	case <-viewIn:
	case <-time.After(2 * time.Second):
		close(release)
		<-done
		t.Fatal("a View waited for a WriteTx")
	}

	var put atomic.Bool
	putDone := make(chan struct{})
	go func() {
		defer close(putDone)
		_, err := db.sess().Put("p", []byte("x"), 0)
		panicOn(err)
		put.Store(true)
	}()
	time.Sleep(50 * time.Millisecond)
	if put.Load() {
		t.Error("a Put returned while a WriteTx held the writers")
	}

	close(release)
	err := <-done
	if commit && err != nil {
		t.Fatalf("Update: %v", err)
	}
	if !commit && !errors.Is(err, rollback) {
		t.Fatalf("Update returned %v, want the rollback error", err)
	}
	<-putDone
	close(viewGo)
	if err := <-viewOut; err != nil {
		t.Error(err)
	}

	want := "old"
	if commit {
		want = "new"
	}
	for _, k := range []string{key(0), key(50), key(99)} {
		v, ok, _, _, err := db.sess().Get(k)
		if err != nil || !ok || string(v) != want {
			t.Fatalf("after the transaction, %s=%q %v %v, want %s", k, v, ok, err, want)
		}
	}
	if _, ok, _, _, _ := db.sess().Get("zz"); ok != commit {
		t.Fatalf("after the transaction, zz found=%v, want %v", ok, commit)
	}
	if v, ok, _, _, _ := db.sess().Get("p"); !ok || string(v) != "x" {
		t.Fatalf("the Put made during the transaction is lost: %q %v", v, ok)
	}
}

// TestSharedTxClearTombstones: Clear(true) in a WriteTx that runs with
// readers going on cannot reinitialize the database under them; it
// tombstones every key (allGone false), and a rollback brings them back.
func TestSharedTxClearTombstones(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	for _, k := range []string{"a", "b", "c"} {
		mustPut(t, db, k, "v")
	}
	panicOn(db.sess().Sync())
	mustPut(t, db, "d", "v") // one in the memtable too
	stop := errors.New("roll back")
	err := db.sess().Update(func(rw *WriteTx) error {
		allGone, err := rw.Clear(true)
		if err != nil {
			return err
		}
		if allGone {
			return errors.New("Clear(true) reinitialized the database with readers going on")
		}
		for _, k := range []string{"a", "b", "c", "d"} {
			mustTxMiss(t, rw, k)
		}
		if n := rw.LenExact(); n != 0 {
			return fmt.Errorf("after Clear(true) the transaction counts %d keys", n)
		}
		return stop
	})
	if !errors.Is(err, stop) {
		t.Fatalf("Update: %v", err)
	}
	for _, k := range []string{"a", "b", "c", "d"} {
		mustGet(t, db, k, "v")
	}
	if n := must(db.sess().LenExact()); n != 4 {
		t.Fatalf("after the rollback, Len = %d, want 4", n)
	}
	panicOn(db.sess().Update(func(rw *WriteTx) error {
		_, err := rw.Clear(true)
		return err
	}))
	for _, k := range []string{"a", "b", "c", "d"} {
		mustMiss(t, db, k)
	}
}
