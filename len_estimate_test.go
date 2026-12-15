package yogadb

import (
	"fmt"
	"testing"
	"time"
)

// TestLenEstimate: LenApprox is an estimate read with no lock. It is
// never below the true count (LenExact); it counts a flushed key
// overwritten or deleted since as if still there until the flush settles
// it, after which it is exact; and it returns at once while a WriteTx
// holds the writers, which LenExact waits for.
func TestLenEstimate(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	defer db.Close()
	key := func(i int) string { return fmt.Sprintf("k%04d", i) }
	for i := 0; i < 100; i++ {
		_, err := db.sess().Put(key(i), []byte("v"), 0)
		panicOn(err)
	}
	check := func(what string, exactWant int64, estWant int64) {
		t.Helper()
		if got := must(db.sess().LenExact()); got != exactWant {
			t.Fatalf("%s: exact %d, want %d", what, got, exactWant)
		}
		est := db.sess().LenApprox()
		if est < exactWant {
			t.Fatalf("%s: estimate %d below the true count %d", what, est, exactWant)
		}
		if estWant >= 0 && est != estWant {
			t.Fatalf("%s: estimate %d, want %d", what, est, estWant)
		}
		big, small := db.sess().LenApproxBigSmall()
		if big+small != est {
			t.Fatalf("%s: LenBigSmall %d+%d, Len %d", what, big, small, est)
		}
	}
	check("new keys in the memtable", 100, 100)
	panicOn(db.sess().Sync())
	check("flushed", 100, 100)

	// Deletes of flushed keys: the writer does not look below the active
	// memtable, so the estimate still counts them, until a flush.
	for i := 0; i < 10; i++ {
		panicOn(db.sess().Delete(key(i)))
	}
	check("flushed keys deleted, not yet flushed", 90, 100)
	panicOn(db.sess().Sync())
	check("deletes flushed", 90, 90)

	// Len inside a View answers now, not at the snapshot, as before.
	ro := must(db.sess().BeginView())
	_, err := db.sess().Put(key(500), []byte("v"), 0)
	panicOn(err)
	if got := ro.LenApprox(); got != 91 {
		t.Fatalf("View Len %d, want 91 (now, not at the snapshot)", got)
	}
	ro.Close()

	// A WriteTx open in another goroutine: Len returns at once.
	tx, err := db.sess().BeginUpdate()
	panicOn(err)
	_, err = tx.Put(key(600), []byte("v"), 0)
	panicOn(err)
	done := make(chan int64, 1)
	go func() { done <- db.sess().LenApprox() }()
	select {
	case n := <-done:
		if n < 91 {
			t.Fatalf("Len during a WriteTx: %d, below 91", n)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Len waited for an open WriteTx")
	}
	if got := tx.LenApprox(); got != 92 {
		t.Fatalf("WriteTx Len %d, want 92 (its own write counted)", got)
	}
	panicOn(tx.Commit())
	check("after the WriteTx", 92, -1)
}
