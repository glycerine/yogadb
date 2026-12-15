package yogadb

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Three waits for a reader that the lock models did not have (found by
// checking formal/tla/ViewGate.tla against the code, step by step): in
// each an operation waited for an open View while it held a lock that
// someone in that View may need.

// waitFrozen waits for a rotation.
func waitFrozen(t *testing.T, db *FlexDB) {
	t.Helper()
	for i := 0; db.mset.Load().frozen == nil; i++ {
		if i > 5000 {
			t.Fatalf("no rotation")
		}
		time.Sleep(time.Millisecond)
	}
}

// waitFlushSettled waits until the Sync and the flusher have stopped
// passing flushMu between them: one holds it in a grace period, waiting
// for the View, and the other waits in lockFlush. Nobody is counted in
// flushAwaited, and flushWaiting has not changed for 20ms. It returns
// flushWaiting.
//
// Which of the two holds flushMu, and whether flushWaiting is still set,
// is decided by a race. The flusher lets flushMu go to the Sync, a
// counted waiter, and takes it back by lockFlush, setting flushWaiting.
// The Sync lets it go and at once takes it again by lockFlushAhead. When
// the Sync wins and clears flushWaiting after the flusher set it, the
// flusher waits with flushWaiting clear: one flag, cleared by whoever
// gets flushMu, as ViewGate.tla has it (fwaiting). Waiting for the flag
// to stay set failed 1 run in 20 ("nobody queued for flushMu").
func waitFlushSettled(t *testing.T, db *FlexDB) bool {
	t.Helper()
	L := &db.topMutRW
	prev := L.flushWaiting.Load()
	for i, same := 0, 0; same < 20; i++ {
		time.Sleep(time.Millisecond)
		w := L.flushWaiting.Load()
		if w == prev && L.flushAwaited.Load() == 0 && db.mset.Load().frozen != nil {
			same++
		} else {
			same = 0
		}
		prev = w
		if i > 5000 {
			t.Fatalf("the Sync and the flusher did not settle")
		}
	}
	return prev
}

// TestUpdateWhileViewOpenWithSyncWaiting: an Update begins while another
// goroutine's View stays open, also when a Sync is waiting for the flush
// that waits for that View.
//
// The flusher waits out the Views open before its rotation holding
// flushMu, and lets flushMu go to a WriteTx begun with a View open
// (GraceYield.tla), which it knows of by flushAwaited. The WriteTx counted
// itself there only after it had waited for flushWaiting to clear. A Sync
// (any second caller of lockFlush) queued behind the flusher keeps
// flushWaiting set for as long as it waits: until the View closes. So
// the transaction was never counted, the flusher never let it in, and
// the Update waited for the View to close. (The test's goroutine holds
// the View until the Update returns: there, a deadlock.)
func TestUpdateWhileViewOpenWithSyncWaiting(t *testing.T) {
	db, _ := openTestDB(t, &Config{BackgroundFlushInterval: time.Hour})
	synced := make(chan error, 1)
	done := make(chan error, 1)
	panicOn(db.sess().View(func(ro *ReadOnlyTx) error {
		_, err := db.sess().Put("a", []byte("1"), 0)
		panicOn(err)
		db.kickFlush()
		// The flusher rotates, and waits for this View in its grace
		// period, holding flushMu.
		waitFrozen(t, db)
		go func() { synced <- db.sess().Sync() }()
		if !waitFlushSettled(t, db) {
			t.Logf("flushWaiting clear: the Sync holds flushMu, the flusher waits")
		}
		go func() {
			done <- db.sess().Update(func(rw *WriteTx) error {
				_, err := rw.Put("k", []byte("v"), 0)
				return err
			})
		}()
		select {
		case err := <-done:
			done = nil
			if err != nil {
				t.Errorf("Update inside a View, a Sync waiting: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Errorf("Update inside a View did not begin in 3s while a Sync waited for the flusher: it waits for its own View to close")
		}
		return nil
	}))
	if done != nil {
		<-done
	}
	select {
	case err := <-synced:
		panicOn(err)
	case <-time.After(20 * time.Second):
		t.Fatalf("Sync did not return after the View closed")
	}
	for k, want := range map[string]string{"a": "1", "k": "v"} {
		if v, ok, _, _, _ := db.sess().Get(k); !ok || string(v) != want {
			t.Errorf("%s: %q %v, want %q", k, v, ok, want)
		}
	}
}

// pauseBetweenChunks makes the next flush stop between two of its install
// chunks until release is closed; between is closed when it is there.
func pauseBetweenChunks(t *testing.T) (between, release chan struct{}) {
	between, release = make(chan struct{}), make(chan struct{})
	var once sync.Once
	testHookBetweenChunks = func() {
		once.Do(func() {
			close(between)
			<-release
		})
	}
	t.Cleanup(func() { testHookBetweenChunks = nil })
	return
}

func putMany(db *FlexDB, n int) {
	b := db.sess().NewBatch()
	for i := 0; i < n; i++ {
		panicOn(b.Set(fmt.Sprintf("k%06d", i), []byte("v"), 0))
	}
	_, err := b.Commit(false)
	panicOn(err)
	b.Close()
}

// TestUpdateBeginDoesNotWaitForView: a WriteTx's begin does not wait for
// a View with the writers stopped.
//
// beginSharedTx asked once whether a View was open. Told none was, it
// flushed the memtable (milliseconds to seconds, writers and readers
// going on), then stopped the writers, rotated what they had written
// meanwhile, and installed that at once: after a grace period that waits
// for every reader registered before it, with no way out. A View opened
// during the flush is such a reader. So the transaction waited for it to
// close, holding flushMu and with every writer stopped: no Put ran for as
// long as that View stayed open, and a Put inside that View was a
// deadlock.
func TestUpdateBeginDoesNotWaitForView(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	putMany(db, 20_000)
	between, release := pauseBetweenChunks(t)

	type begun struct {
		tx  *WriteTx
		err error
	}
	began := make(chan begun, 1)
	go func() {
		tx, err := db.crossSess().BeginUpdate() // used by the test's goroutine
		began <- begun{tx, err}
	}()
	// BeginUpdate found no View open, and is flushing the memtable.
	select {
	case <-between:
	case b := <-began:
		t.Fatalf("BeginUpdate (err %v) did not flush in chunks: this test needs it to", b.err)
	case <-time.After(10 * time.Second):
		t.Fatal("BeginUpdate never reached the hook")
	}
	// Meanwhile a View opens, and a writer writes.
	ro := must(db.sess().BeginView())
	closed := false
	closeView := func() {
		if !closed {
			closed = true
			ro.Close()
		}
	}
	defer closeView()
	_, err := db.sess().Put("w", []byte("1"), 0)
	panicOn(err)
	close(release)

	var b begun
	select {
	case b = <-began:
	case <-time.After(3 * time.Second):
		t.Errorf("BeginUpdate did not return in 3s with a View open that opened while it flushed: it waits for that View, with the writers stopped")
		closeView()
		b = <-began
	}
	panicOn(b.err)
	tx := b.tx
	if v, ok, _, _, err := tx.Get("w"); err != nil || !ok || string(v) != "1" {
		t.Errorf("tx.Get(w) = %q %v %v, want 1", v, ok, err)
	}
	if v, ok, _, _, err := tx.Get("k012345"); err != nil || !ok || string(v) != "v" {
		t.Errorf("tx.Get(k012345) = %q %v %v, want v", v, ok, err)
	}
	_, err = tx.Put("t", []byte("2"), 0)
	panicOn(err)
	panicOn(tx.Commit())
	closeView()
	panicOn(db.sess().Sync())
	for k, want := range map[string]string{"w": "1", "t": "2", "k000000": "v", "k019999": "v"} {
		if v, ok, _, _, _ := db.sess().Get(k); !ok || string(v) != want {
			t.Errorf("%s: %q %v, want %q", k, v, ok, want)
		}
	}
}

// TestSyncDoesNotWaitForLaterView: Sync returns once the memtable it
// started with is installed. A View that opened during that install is
// not one it waits for.
//
// After its flush, Sync swaps the empty active memtable for the spare
// (swapToSpare), and first waited, holding flushMu, for the grace period
// that lets the spare be reused: for every reader registered by then,
// that View among them, with no yield. Sync did not return until the View
// closed; behind it waited the flusher, maintenance and every WriteTx,
// and an Update while that View stayed open waited for it.
func TestSyncDoesNotWaitForLaterView(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	putMany(db, 100_000)
	between, release := pauseBetweenChunks(t)

	synced := make(chan error, 1)
	go func() { synced <- db.sess().Sync() }()
	select {
	case <-between:
	case err := <-synced:
		t.Fatalf("Sync (err %v) did not flush in chunks: this test needs it to", err)
	case <-time.After(10 * time.Second):
		t.Fatal("Sync never reached the hook")
	}
	// After the rotation: this View reads the frozen memtable or what is
	// installed of it, and the install does not wait for it.
	ro := must(db.sess().BeginView())
	closed := false
	closeView := func() {
		if !closed {
			closed = true
			ro.Close()
		}
	}
	defer closeView()
	close(release)
	select {
	case err := <-synced:
		panicOn(err)
	case <-time.After(3 * time.Second):
		t.Errorf("Sync did not return in 3s with a View open that opened during its install: it waits for that View, holding flushMu")
		closeView()
		panicOn(<-synced)
	}
	// And an Update with that View open begins.
	done := make(chan error, 1)
	go func() {
		done <- db.sess().Update(func(rw *WriteTx) error {
			_, err := rw.Put("t", []byte("2"), 0)
			return err
		})
	}()
	select {
	case err := <-done:
		panicOn(err)
	case <-time.After(3 * time.Second):
		t.Errorf("Update did not begin in 3s with that View open")
		closeView()
		panicOn(<-done)
	}
	closeView()
	if v, ok, _, _, _ := db.sess().Get("t"); !ok || string(v) != "2" {
		t.Errorf("t: %q %v, want 2", v, ok)
	}
}

// TestSyncSwapDoesNotWaitForView: the rotation of an empty memtable, which
// Sync does to swap in the spare, needs no grace period.
//
// The spare's own grace period over, swapToSpare rotates the empty active
// memtable, and Sync flushes the "frozen" one, which holds nothing. That
// flush began, as every flush does, by waiting for the readers registered
// before the rotation: for a View open at that moment, though there was
// nothing to install under it.
func TestSyncSwapDoesNotWaitForView(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	putMany(db, 100_000)
	// A Sync that leaves the big memtable as the spare, not swapped in: a
	// View open during its install keeps the spare's grace period going.
	between, release := pauseBetweenChunks(t)
	synced := make(chan error, 1)
	go func() { synced <- db.sess().Sync() }()
	select {
	case <-between:
	case <-time.After(10 * time.Second):
		t.Fatal("Sync never reached the hook")
	}
	ro := must(db.sess().BeginView())
	close(release)
	select {
	case err := <-synced:
		panicOn(err)
	case <-time.After(10 * time.Second):
		ro.Close()
		t.Fatalf("Sync did not return (TestSyncDoesNotWaitForLaterView)")
	}
	ro.Close()
	if db.spare == nil || db.spare.slotCap() < swapToSpareMin {
		t.Skipf("no spare to swap in")
	}
	// The spare's grace period ends (any writer's reclaim runs one).
	db.mvcc.flushGrace()

	// A View opens, and stays. The next Sync swaps the spare in.
	ro = must(db.sess().BeginView())
	closed := false
	closeView := func() {
		if !closed {
			closed = true
			ro.Close()
		}
	}
	defer closeView()
	rot := db.rotations
	go func() { synced <- db.sess().Sync() }()
	select {
	case err := <-synced:
		panicOn(err)
	case <-time.After(3 * time.Second):
		t.Errorf("Sync, with nothing to flush, did not return in 3s with a View open: it waits for that View to drop the empty memtable it rotated")
		closeView()
		panicOn(<-synced)
	}
	if db.rotations == rot {
		t.Logf("note: Sync did not swap the spare in; the wait was not tried")
	}
}

// TestSyncReturnsAfterFlushInPlace: Sync returns when what it started
// with is in FlexSpace, however it got there.
//
// Sync waited for the rotation that follows its call. A maintenance
// operation that gets the exclusive lock first flushes the memtable where
// it is, with no rotation. Then every flush Sync tried found nothing to
// do, and Sync never returned: it span, a core busy, until someone wrote
// a key for it to rotate.
func TestSyncReturnsAfterFlushInPlace(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	_, err := db.sess().Put("a", []byte("1"), 0)
	panicOn(err)
	var once sync.Once
	testHookSyncBeforeFlush = func() {
		once.Do(func() {
			// Flushes the memtable under the exclusive lock.
			_, err := db.sess().VacuumKV()
			panicOn(err)
		})
	}
	t.Cleanup(func() { testHookSyncBeforeFlush = nil })
	synced := make(chan error, 1)
	go func() { synced <- db.sess().Sync() }()
	select {
	case err := <-synced:
		panicOn(err)
	case <-time.After(3 * time.Second):
		t.Errorf("Sync did not return in 3s after a vacuum flushed the memtable it was to rotate")
		// A write gives it its rotation.
		_, err := db.sess().Put("b", []byte("2"), 0)
		panicOn(err)
		panicOn(<-synced)
	}
	if v, ok, _, _, _ := db.sess().Get("a"); !ok || string(v) != "1" {
		t.Errorf("a: %q %v, want 1", v, ok)
	}
}

// TestSyncDoesNotWaitForLaterRotation: Sync returns once what was written
// before it is in FlexSpace. A memtable rotated after that, with what was
// written later, is not one it waits for, nor are the Views that one's
// install waits for (formal/tla/ViewGate.tla, SyncReturnsWhenDone).
//
// Sync took "nothing frozen" for "mine is installed", and took flushMu
// with lockFlush. So with its own memtable installed by someone else, and
// the flusher waiting out a View before the install of the next one, Sync
// queued behind the flusher, which lets flushMu go only to a counted
// waiter, and then would have flushed that next memtable itself: it
// returned when the View closed.
func TestSyncDoesNotWaitForLaterRotation(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	_, err := db.sess().Put("a", []byte("1"), 0)
	panicOn(err)
	var ro *ReadOnlyTx
	closed := false
	closeView := func() {
		if ro != nil && !closed {
			closed = true
			ro.Close()
		}
	}
	defer closeView()
	flushed := make(chan error, 1)
	var once sync.Once
	testHookSyncBeforeFlush = func() {
		once.Do(func() {
			// Someone else flushes what Sync started with.
			panicOn(db.doFlush())
			// A View opens, a writer writes, and the flusher rotates
			// that: its install waits for the View.
			ro = must(db.crossSess().BeginView()) // closed by the test's goroutine
			_, err := db.sess().Put("b", []byte("2"), 0)
			panicOn(err)
			go func() { flushed <- db.doFlush() }()
			waitFrozen(t, db)
		})
	}
	t.Cleanup(func() { testHookSyncBeforeFlush = nil })
	synced := make(chan error, 1)
	go func() { synced <- db.sess().Sync() }()
	select {
	case err := <-synced:
		panicOn(err)
	case <-time.After(3 * time.Second):
		t.Errorf("Sync did not return in 3s: what it started with is in FlexSpace, and it waits for a View that a later memtable's install waits for")
		closeView()
		panicOn(<-synced)
	}
	if ro == nil {
		t.Fatalf("the hook did not run")
	}
	// The later memtable is still waiting for the View.
	if !t.Failed() {
		select {
		case err := <-flushed:
			t.Errorf("the flusher (err %v) did not wait for the View open before its rotation", err)
			flushed <- err
		default:
		}
	}
	closeView()
	panicOn(<-flushed)
	for k, want := range map[string]string{"a": "1", "b": "2"} {
		if v, ok, _, _, _ := db.sess().Get(k); !ok || string(v) != want {
			t.Errorf("%s: %q %v, want %q", k, v, ok, want)
		}
	}
}

// A Sync that asked for flushMu before a WriteTx's begin did is not passed
// by it. Taking flushMu as a waiter only (08e7850), Sync gave way to every
// lockFlush that came while it waited: against four goroutines in a loop
// of Updates it took 32ms on average where it had taken 10ms.
func TestSyncNotPassedByLaterLockFlush(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	if _, err := db.sess().Put("a", []byte("1"), 0); err != nil {
		t.Fatal(err)
	}
	L := &db.topMutRW
	// Set once Sync has had flushMu and found something to flush.
	var syncGotIn atomic.Bool
	testHookSyncBeforeFlush = func() { syncGotIn.Store(true) }
	t.Cleanup(func() { testHookSyncBeforeFlush = nil })

	L.lockFlush()
	syncDone := make(chan error, 1)
	go func() { syncDone <- db.sess().Sync() }()
	for i := 0; L.flushAwaited.Load() == 0; i++ {
		if i > 5000 {
			t.Fatalf("Sync did not ask for flushMu")
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond) // Sync waits in flushMu.Lock

	// What a WriteTx's begin does with no View open, after Sync asked.
	asking := make(chan struct{})
	sawSync := make(chan bool, 1)
	go func() {
		close(asking)
		L.lockFlush()
		time.Sleep(50 * time.Millisecond)
		sawSync <- syncGotIn.Load()
		L.unlockFlush()
	}()
	<-asking
	time.Sleep(50 * time.Millisecond) // it waits in flushMu.Lock, behind Sync

	L.unlockFlush()
	if !<-sawSync {
		t.Errorf("a lockFlush that came after Sync got flushMu before it")
	}
	select {
	case err := <-syncDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("Sync did not return")
	}
}
