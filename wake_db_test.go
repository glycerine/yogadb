package yogadb

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// The waits of the database, each blocked until woken (wake.go), none
// polling: what wakes each one, and that nothing else is needed.

// blocked reports, after giving it every chance to run, that the
// goroutine that will close done has not.
func blocked(done <-chan struct{}) bool {
	for i := 0; i < 2000; i++ {
		runtime.Gosched()
	}
	select {
	case <-done:
		return false
	case <-time.After(20 * time.Millisecond):
		return true
	}
}

func returns(t *testing.T, what string, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatalf("%v: still waiting after 20s: its wake was lost", what)
	}
}

// ---- the caller's own mutex, in a synctest bubble ----

// A caller may hold a mutex of its own across a call into the database
// while another of its goroutines waits for that mutex. In a synctest
// bubble the clock then stands still (the goroutine waiting for the mutex
// is not durably blocked), so the call must not need it. Sync did: with a
// reader registered when its flush began its grace period, it yielded 50
// times and then slept 20us, and that sleep never ended (a test of a
// caller, a full-text search shard that syncs under its own lock, hung
// so). Here the reader is a View, which is closed only once the Sync is
// waiting for it and the third goroutine for the mutex.
func TestSyncUnderCallerMutexInBubble(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db, _ := openTestDB(t, &Config{BackgroundFlushInterval: time.Hour})
		_, err := db.sess().Put("a", []byte("1"), 0)
		panicOn(err)

		var mu sync.Mutex // the caller's
		opened, closeView := make(chan struct{}), make(chan struct{})
		viewDone, syncDone, thirdDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
		go func() {
			defer close(viewDone)
			panicOn(db.sess().View(func(ro *ReadOnlyTx) error {
				close(opened)
				<-closeView
				return nil
			}))
		}()
		<-opened
		go func() {
			defer close(syncDone)
			sess := db.NewSessionPerGoro()
			defer sess.Close()
			mu.Lock()
			defer mu.Unlock()
			_, err := sess.Put("b", []byte("2"), 0)
			panicOn(err)
			panicOn(sess.Sync()) // rotates, and waits for the View
		}()
		// The Sync is waiting out the View: counted as a waiter for the
		// grace period, with the caller's mutex held.
		for db.mvcc.gw.waiters.Load() == 0 {
			runtime.Gosched()
		}
		var wants atomic.Bool
		go func() {
			defer close(thirdDone)
			wants.Store(true)
			mu.Lock() // not a durable block: the bubble's clock stops
			mu.Unlock()
		}()
		for !wants.Load() {
			runtime.Gosched()
		}
		// Long enough for a wait that yields and then sleeps to be in its
		// sleep.
		for i := 0; i < 100000; i++ {
			runtime.Gosched()
		}
		select {
		case <-syncDone:
			t.Fatalf("the Sync returned with the View open before its rotation still open")
		default:
		}
		close(closeView)
		<-viewDone
		<-syncDone
		<-thirdDone
	})
}

// The same, as it happened: no View, only Gets, each registered for a
// moment, some of them when a flush begins its grace period. Two
// goroutines take the caller's mutex in turn to write and Sync, so one of
// them is waiting for it, not durably blocked, nearly all the time.
func TestSyncUnderCallerMutexWithGetsInBubble(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db, _ := openTestDB(t, &Config{BackgroundFlushInterval: time.Hour})
		for i := 0; i < 100; i++ {
			_, err := db.sess().Put(fmt.Sprintf("k%03d", i), []byte("v"), 0)
			panicOn(err)
		}
		var mu sync.Mutex // the caller's
		var stop atomic.Bool
		var readers, writers sync.WaitGroup
		for r := 0; r < 4; r++ {
			readers.Add(1)
			go func() {
				defer readers.Done()
				sess := db.NewSessionPerGoro()
				defer sess.Close()
				for i := 0; !stop.Load(); i++ {
					_, _, _, _, err := sess.Get(fmt.Sprintf("k%03d", i%100))
					panicOn(err)
				}
			}()
		}
		rounds := 300
		if testing.Short() {
			rounds = 50
		}
		for w := 0; w < 2; w++ {
			writers.Add(1)
			go func() {
				defer writers.Done()
				sess := db.NewSessionPerGoro()
				defer sess.Close()
				for i := 0; i < rounds; i++ {
					mu.Lock()
					_, err := sess.Put(fmt.Sprintf("k%03d", (i*7+w)%100), []byte(fmt.Sprint(i)), 0)
					panicOn(err)
					panicOn(sess.Sync())
					mu.Unlock()
				}
			}()
		}
		writers.Wait()
		stop.Store(true)
		readers.Wait()
	})
}

// ---- the grace period ----

func newTestMVCC(stripes int) *mvccState {
	mv := &mvccState{}
	mv.init(stripes, make([]readStripe, stripes))
	return mv
}

// The flusher's wait is ended by the reader it waits for, as that reader
// unregisters: a point read here.
func TestGraceWaitWokenByReaderLeaving(t *testing.T) {
	m := newTestMVCC(4)
	e := m.register(2)
	done := make(chan struct{})
	var ok bool
	go func() { ok = m.graceWait(e, nil); close(done) }()
	waitFor(t, "the waiter to be counted", func() bool { return m.gw.waiters.Load() == 1 })
	if !blocked(done) {
		t.Fatalf("the grace period ended with a reader registered before it still there")
	}
	m.unregister(2, e)
	returns(t, "graceWait after the reader left", done)
	if !ok || m.doneE.Load() <= e {
		t.Fatalf("graceWait = %v, doneE = %v, want true and a grace period ended after epoch %v", ok, m.doneE.Load(), e)
	}
	if n := m.gw.waiters.Load(); n != 0 {
		t.Fatalf("waiters = %v after the wait, want 0", n)
	}
}

// And by a View closing.
func TestGraceWaitWokenByViewClosing(t *testing.T) {
	db, _ := openTestDB(t, &Config{BackgroundFlushInterval: time.Hour})
	m := &db.mvcc
	_, i, e := db.beginSnapshot()
	if n := m.views[e&1].Load(); n != 1 {
		t.Fatalf("views[%v] = %v with one View registered, want 1", e&1, n)
	}
	done := make(chan struct{})
	go func() { m.graceWait(e, nil); close(done) }()
	waitFor(t, "the waiter to be counted", func() bool { return m.gw.waiters.Load() == 1 })
	if !blocked(done) {
		t.Fatalf("the grace period ended with a View registered before it still open")
	}
	db.endSnapshot(i, e)
	returns(t, "graceWait after the View closed", done)
	if n := m.views[0].Load() + m.views[1].Load(); n != 0 {
		t.Fatalf("views = %v with no View registered, want 0", n)
	}
}

// Readers that come and go in the new parity do not wake a flusher
// waiting out a View: with a Get every microsecond, it would never rest.
func TestGraceWaitNotWokenByLaterReaders(t *testing.T) {
	m := newTestMVCC(4)
	e := m.registerView(0)
	done := make(chan struct{})
	go func() { m.graceWait(e, nil); close(done) }()
	waitFor(t, "the waiter to flip the epoch", func() bool {
		return m.gw.waiters.Load() == 1 && m.epoch.Load() == e+1 && !m.graceBusy.Load()
	})
	g := m.gw.gen()
	for i := 0; i < 10000; i++ {
		e2 := m.register(uint32(i) & 3)
		if e2 != e+1 {
			t.Fatalf("a reader registered at epoch %v, want %v", e2, e+1)
		}
		m.unregister(uint32(i)&3, e2)
	}
	if g2 := m.gw.gen(); g2 != g {
		t.Fatalf("%v wakes from readers the grace period does not wait for", g2-g)
	}
	m.views[e&1].Add(-1)
	m.unregister(0, e)
	returns(t, "graceWait after the View closed", done)
}

// The flusher stops waiting when a View or maintenance operation starts
// waiting for flushMu (GraceYield.tla): awaitFlush wakes it, and it finds
// its stop condition true.
func TestGraceWaitStopsForFlushWaiter(t *testing.T) {
	db, _ := openTestDB(t, &Config{BackgroundFlushInterval: time.Hour})
	m, L := &db.mvcc, &db.topMutRW
	_, i, e := db.beginSnapshot()
	defer db.endSnapshot(i, e)
	done := make(chan struct{})
	var ok bool
	go func() { ok = m.graceWait(e, L.flushIsAwaited); close(done) }()
	waitFor(t, "the waiter to be counted", func() bool { return m.gw.waiters.Load() == 1 })
	if !blocked(done) {
		t.Fatalf("graceWait returned with a View open and nobody waiting for flushMu")
	}
	L.awaitFlush()
	defer L.flushAwaited.Add(-1)
	returns(t, "graceWait after awaitFlush", done)
	if ok {
		t.Fatalf("graceWait reported the grace period ended, with the View still open")
	}
}

// A waiter that finds graceBusy held is woken by whoever lets it go
// (missed, releaseGrace): no reader's leaving would tell it.
func TestGraceWaitWokenByGraceBusyRelease(t *testing.T) {
	m := newTestMVCC(4)
	e := m.epoch.Load()
	if !m.graceBusy.CompareAndSwap(false, true) {
		t.Fatalf("graceBusy held at the start")
	}
	done := make(chan struct{})
	var ok bool
	go func() { ok = m.graceWait(e, nil); close(done) }()
	waitFor(t, "the waiter to say it missed graceBusy", func() bool {
		return m.gw.waiters.Load() == 1 && m.missed.Load()
	})
	if !blocked(done) {
		t.Fatalf("graceWait returned while graceBusy was held by another")
	}
	// The holder runs the whole grace period, as a writer's
	// advanceGrace might, and lets go.
	m.flip()
	if !m.drained() {
		t.Fatalf("not drained with no reader")
	}
	m.endGrace()
	m.releaseGrace()
	returns(t, "graceWait after graceBusy was let go", done)
	if !ok {
		t.Fatalf("graceWait = false, want true: the grace period ended")
	}
	if m.missed.Load() {
		t.Fatalf("missed still set after the release that answered it")
	}
}

// graceWaitReads waits for a point read, and is woken when it leaves.
func TestGraceWaitReadsWaitsForPointRead(t *testing.T) {
	m := newTestMVCC(4)
	e := m.register(1)
	done := make(chan struct{})
	var ok bool
	go func() { ok = m.graceWaitReads(e); close(done) }()
	waitFor(t, "the waiter to be counted", func() bool { return m.gw.waiters.Load() == 1 })
	if !blocked(done) {
		t.Fatalf("graceWaitReads returned with a point read registered")
	}
	m.unregister(1, e)
	returns(t, "graceWaitReads after the read left", done)
	if !ok {
		t.Fatalf("graceWaitReads = false with no View anywhere, want true")
	}
}

// graceWaitReads has no more than a moment for a View: its caller holds a
// lock that someone in a View may need. It waits graceViewWait, blocked,
// and then says no.
func TestGraceWaitReadsGivesUpForView(t *testing.T) {
	// A View registered at the epoch asked about.
	m := newTestMVCC(4)
	e := m.registerView(3)
	t0 := time.Now()
	if m.graceWaitReads(e) {
		t.Fatalf("graceWaitReads = true with a View registered at that epoch")
	}
	if d := time.Since(t0); d < graceViewWait {
		t.Fatalf("graceWaitReads gave up on a View after %v, before graceViewWait (%v)", d, graceViewWait)
	}
	if n := m.gw.waiters.Load(); n != 0 {
		t.Fatalf("waiters = %v after giving up, want 0", n)
	}
	// Closed, it is in nobody's way.
	m.views[e&1].Add(-1)
	m.unregister(3, e)
	if !m.graceWaitReads(e) {
		t.Fatalf("graceWaitReads = false with the View closed")
	}

	// A View registered before the epoch asked about, in the other
	// parity: the grace period that began before e waits for it, and
	// the next cannot start until that one ends.
	m = newTestMVCC(4)
	e1 := m.registerView(0)
	if m.graceEndedSince(e1) { // flips to e1+1; the View keeps it going
		t.Fatalf("a grace period ended with a View from before it open")
	}
	e2 := m.epoch.Load()
	if e2 != e1+1 {
		t.Fatalf("epoch %v, want %v", e2, e1+1)
	}
	if m.graceWaitReads(e2) {
		t.Fatalf("graceWaitReads = true: the earlier grace period, which a View holds open, must end first")
	}
	m.views[e1&1].Add(-1)
	m.unregister(0, e1)
	if !m.graceWaitReads(e2) {
		t.Fatalf("graceWaitReads = false with the View closed")
	}

	// A View registered after the flip that follows e is not waited
	// for and is not in the way, though it is in the other parity.
	m = newTestMVCC(4)
	p := m.register(2) // a point read holds the grace period open
	e = p
	done := make(chan struct{})
	var ok bool
	go func() { ok = m.graceWaitReads(e); close(done) }()
	waitFor(t, "the waiter to flip the epoch", func() bool {
		return m.gw.waiters.Load() == 1 && m.epoch.Load() == e+1 && !m.graceBusy.Load()
	})
	v := m.registerView(1) // at e+1
	if v != e+1 {
		t.Fatalf("the View registered at epoch %v, want %v", v, e+1)
	}
	time.Sleep(3 * graceViewWait) // no patience is running: it waits on
	select {
	case <-done:
		t.Fatalf("graceWaitReads returned %v with the point read still registered: it has no bound for those", ok)
	default:
	}
	m.unregister(2, p)
	returns(t, "graceWaitReads after the point read left", done)
	if !ok {
		t.Fatalf("graceWaitReads = false for a View registered after the flip")
	}
	m.views[v&1].Add(-1)
	m.unregister(1, v)
}

// A View that closes within the moment it is given is waited for, and
// its closing ends the wait: an Update begun while a short View is open
// is not refused for it. (Refused at once, 97 in 100 were, with Views and
// Updates in a loop.)
func TestGraceWaitReadsWaitsOutShortView(t *testing.T) {
	m := newTestMVCC(4)
	m.viewPatience = time.Hour // only the closing can end it
	e := m.registerView(3)
	done := make(chan struct{})
	var ok bool
	go func() { ok = m.graceWaitReads(e); close(done) }()
	waitFor(t, "the waiter to be counted", func() bool { return m.gw.waiters.Load() == 1 })
	if !blocked(done) {
		t.Fatalf("graceWaitReads returned at once with a View in its way")
	}
	m.views[e&1].Add(-1)
	m.unregister(3, e)
	returns(t, "graceWaitReads after the View closed", done)
	if !ok {
		t.Fatalf("graceWaitReads = false though the View closed while it waited")
	}
}

// Where the clock cannot move, the wait is still ended by the View
// closing: in a synctest bubble with a goroutine waiting for a mutex,
// which is not a durable block.
func TestGraceWaitReadsNeedsNoClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newTestMVCC(4)
		e := m.registerView(3)
		var mu sync.Mutex
		mu.Lock()
		done, third := make(chan struct{}), make(chan struct{})
		var ok bool
		var wants atomic.Bool
		go func() { ok = m.graceWaitReads(e); close(done) }()
		go func() {
			defer close(third)
			wants.Store(true)
			mu.Lock() // the clock stops here
			mu.Unlock()
		}()
		for m.gw.waiters.Load() == 0 || !wants.Load() {
			runtime.Gosched()
		}
		for i := 0; i < 100000; i++ {
			runtime.Gosched()
		}
		select {
		case <-done:
			t.Fatalf("graceWaitReads returned %v with the View open and the clock stopped", ok)
		default:
		}
		m.views[e&1].Add(-1)
		m.unregister(3, e)
		<-done
		if !ok {
			t.Fatalf("graceWaitReads = false though the View closed while it waited")
		}
		mu.Unlock()
		<-third
	})
}

// A View that opens while graceWaitReads waits for a point read, in the
// parity it waits for (the grace period before had not ended, so the
// epoch had not moved): the waiter finds it when the read leaves, and
// from then has patience for it of graceViewWait, no more.
func TestGraceWaitReadsGivesUpForLaterView(t *testing.T) {
	m := newTestMVCC(4)
	p0 := m.register(0)        // a point read at epoch 0
	if m.graceEndedSince(p0) { // flips to 1; p0 keeps that grace period going
		t.Fatalf("a grace period ended with a reader from before it")
	}
	e := m.epoch.Load() // 1: the drop we ask about
	done := make(chan struct{})
	var ok bool
	go func() { ok = m.graceWaitReads(e); close(done) }()
	waitFor(t, "the waiter to be counted", func() bool { return m.gw.waiters.Load() == 1 })
	if !blocked(done) {
		t.Fatalf("graceWaitReads returned with a point read in its way")
	}
	v := m.registerView(1) // at epoch 1: in e's parity, in the way
	if v != e {
		t.Fatalf("the View registered at epoch %v, want %v", v, e)
	}
	m.unregister(0, p0)
	returns(t, "graceWaitReads after the point read left", done)
	if ok {
		t.Fatalf("graceWaitReads = true with a View registered at the epoch asked about")
	}
	m.views[v&1].Add(-1)
	m.unregister(1, v)
}

// A reader that counts itself, finds the epoch moved, and uncounts wakes
// the waiter that may have read its count (GraceWake_Bug_noretrywake).
// Many readers register and leave while grace periods are waited for,
// one after another; none is waited for more than a moment.
func TestGraceWaitUnderReaders(t *testing.T) {
	m := newTestMVCC(8)
	var stop atomic.Bool
	var readers sync.WaitGroup
	for r := 0; r < 8; r++ {
		readers.Add(1)
		go func(r int) {
			defer readers.Done()
			for i := 0; !stop.Load(); i++ {
				s := uint32(r+i) & 7
				if i%64 == 0 {
					e := m.registerView(s)
					m.views[e&1].Add(-1)
					m.unregister(s, e)
					continue
				}
				m.unregister(s, m.register(s))
			}
		}(r)
	}
	rounds := 20000
	if testing.Short() {
		rounds = 2000
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < rounds; i++ {
			e := m.epoch.Load()
			if i%3 == 0 {
				m.advanceGraceAt(time.Now().UnixNano() + int64(time.Hour))
			}
			if !m.graceWait(e, nil) {
				panic("graceWait with no stop returned false")
			}
			if m.doneE.Load() <= e {
				panic(fmt.Sprintf("graceWait returned with doneE %v, not past %v", m.doneE.Load(), e))
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(120 * time.Second):
		t.Fatalf("a grace period was never seen to end: epoch %v doneE %v waiters %v missed %v",
			m.epoch.Load(), m.doneE.Load(), m.gw.waiters.Load(), m.missed.Load())
	}
	stop.Store(true)
	readers.Wait()
	for i := range m.rs {
		if a, b := m.rs[i].rc[0].Load(), m.rs[i].rc[1].Load(); a != 0 || b != 0 {
			t.Fatalf("stripe %v counts %v, %v with no reader", i, a, b)
		}
	}
	if n := m.views[0].Load() + m.views[1].Load(); n != 0 {
		t.Fatalf("views = %v with no View", n)
	}
}

// ---- a write's wait for the watermark ----

// commitWait blocks on the reservation it waits for, and the writer that
// clears it wakes it.
func TestCommitWaitWokenByClear(t *testing.T) {
	db := &FlexDB{}
	db.mvcc.init(4, make([]readStripe, 4))
	m := &db.mvcc
	m.reserve(2, 100) // a writer in flight, reserved at 100
	done := make(chan struct{})
	go func() { db.commitWait(200); close(done) }()
	waitFor(t, "the waiter to be counted on the slot", func() bool { return m.pend[2].w.waiters.Load() == 1 })
	for i := range m.pend {
		if i != 2 && m.pend[i].w.waiters.Load() != 0 {
			t.Fatalf("the wait is counted on slot %v, which holds no reservation", i)
		}
	}
	if !blocked(done) {
		t.Fatalf("commitWait(200) returned with a reservation at 100 still held")
	}
	m.clear(2)
	returns(t, "commitWait after the reservation was cleared", done)
	if v := m.visible.Load(); v != 200 {
		t.Fatalf("visible = %v after commitWait(200), want 200", v)
	}
	// Nothing to wait for: a reservation at or above h, and none.
	m.reserve(1, 300)
	db.commitWait(250)
	if v := m.visible.Load(); v != 250 {
		t.Fatalf("visible = %v after commitWait(250), want 250", v)
	}
	m.clear(1)
}

// Writers that wait for each other, many at once: every wait ends.
func TestCommitWaitManyWriters(t *testing.T) {
	db := &FlexDB{}
	const stripes = 8
	db.mvcc.init(stripes, make([]readStripe, stripes))
	m := &db.mvcc
	var clock atomic.Int64
	clock.Store(1)
	rounds := 20000
	if testing.Short() {
		rounds = 2000
	}
	var writers sync.WaitGroup
	for w := 0; w < stripes; w++ {
		writers.Add(1)
		go func(w uint32) {
			defer writers.Done()
			for i := 0; i < rounds; i++ {
				m.reserve(w, HLC(clock.Load())) // V1: the clock, then the HLC above it
				h := HLC(clock.Add(1))
				m.clear(w)
				db.commitWait(h)
				if v := m.visible.Load(); HLC(v) < h {
					panic(fmt.Sprintf("commitWait(%v) returned with visible %v", h, v))
				}
			}
		}(uint32(w))
	}
	done := make(chan struct{})
	go func() { writers.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(120 * time.Second):
		t.Fatalf("writers still waiting for the watermark: visible %v clock %v", m.visible.Load(), clock.Load())
	}
}

// ---- the lock waits ----

func newTestLocks() *dbLocks {
	l := &dbLocks{}
	l.init()
	return l
}

// A sweeper of the read stripes waits for the readers the last sweep held
// up (rule R1), and the last of them to get its stripe wakes it.
func TestWaitReadersInWokenByLastReader(t *testing.T) {
	l := newTestLocks()
	l.gateWaiters.Add(2) // two readers held up, as lockRead counts them
	done := make(chan struct{})
	go func() { l.waitReadersIn(); close(done) }()
	waitFor(t, "the sweeper to be counted", func() bool { return l.readersIn.waiters.Load() == 1 })
	l.readerIn()
	if !blocked(done) {
		t.Fatalf("the sweeper went on with a reader still held up")
	}
	l.readerIn()
	returns(t, "waitReadersIn after the last reader got its stripe", done)
}

// The whole of it: readers held up by a sweep get in before the next one.
func TestSweepWaitsForHeldUpReaders(t *testing.T) {
	l := newTestLocks()
	l.flushMu.Lock()
	l.sweepR()
	const n = 8
	var in sync.WaitGroup
	for i := 0; i < n; i++ {
		in.Add(1)
		go func() {
			defer in.Done()
			l.unlockRead(l.lockRead())
		}()
	}
	waitFor(t, "the readers to be held up", func() bool { return l.gateWaiters.Load() == n })
	l.unsweepR()
	l.sweepR() // waits for all n
	if g := l.gateWaiters.Load(); g != 0 {
		t.Fatalf("a sweep began with %v readers of the last one still held up", g)
	}
	l.unsweepR()
	l.flushMu.Unlock()
	in.Wait()
}

// A View or maintenance operation waits while the flusher waits for
// flushMu, and whoever gets flushMu by lockFlush wakes it.
func TestWaitNoFlushWaitingWokenByLockFlush(t *testing.T) {
	l := newTestLocks()
	l.flushMu.Lock() // someone has it
	got := make(chan struct{})
	go func() { l.lockFlush(); close(got) }() // the flusher: sets flushWaiting, waits
	waitFor(t, "flushWaiting to be set", l.flushWaiting.Load)
	done := make(chan struct{})
	go func() { l.waitNoFlushWaiting(); close(done) }()
	waitFor(t, "the waiter to be counted", func() bool { return l.flushClear.waiters.Load() == 1 })
	if !blocked(done) {
		t.Fatalf("waitNoFlushWaiting returned with the flusher waiting for flushMu")
	}
	l.flushMu.Unlock() // the flusher gets it, and clears flushWaiting
	<-got
	returns(t, "waitNoFlushWaiting after the flusher got flushMu", done)
	l.unlockFlush()
}

// The flusher, having let flushMu go to a waiter (yieldFlush), takes it
// back once one has been admitted: the admitted one wakes it.
func TestYieldFlushWokenByAdmission(t *testing.T) {
	l := newTestLocks()
	for _, how := range []struct {
		name string
		lock func()
	}{
		{"lockFlushWaiter", l.lockFlushWaiter},
		{"lockFlushAhead", l.lockFlushAhead},
	} {
		l.lockFlush() // the flusher
		back := make(chan struct{})
		go func() { l.yieldFlush(); close(back) }()
		waitFor(t, "the flusher to let flushMu go", func() bool { return l.admitted.waiters.Load() == 1 })
		if !blocked(back) {
			t.Fatalf("%v: yieldFlush took flushMu back with nobody admitted", how.name)
		}
		how.lock() // admitted: holds flushMu
		if !blocked(back) {
			t.Fatalf("%v: yieldFlush returned while the admitted one holds flushMu", how.name)
		}
		l.unlockFlush()
		returns(t, how.name+": yieldFlush after the admitted one let flushMu go", back)
		l.unlockFlush()
	}
}

// Lock waits for the Gets in the fast path (closeFastGate), and the last
// one out of each stripe wakes it.
func TestCloseFastGateWokenByLastGet(t *testing.T) {
	l := newTestLocks()
	a, b := &l.stripes[1], &l.stripes[5]
	a.fg.Add(2) // two Gets counted on one stripe
	b.fg.Add(1)
	done := make(chan struct{})
	go func() { l.closeFastGate(); close(done) }()
	waitFor(t, "the closer to be counted", func() bool { return l.fastOut.waiters.Load() == 1 })
	l.fastLeave(a)
	l.fastLeave(b)
	if !blocked(done) {
		t.Fatalf("closeFastGate returned with a Get still in the fast path")
	}
	// A Get that comes now counts itself, finds the gate shut, and
	// uncounts: it wakes the closer too, which still waits for a.
	c := &l.stripes[2]
	c.fg.Add(1)
	if !l.fastGate.Load() {
		t.Fatalf("the gate is not shut")
	}
	l.fastLeave(c)
	if !blocked(done) {
		t.Fatalf("closeFastGate returned with a Get still in the fast path")
	}
	l.fastLeave(a)
	returns(t, "closeFastGate after the last Get left", done)
	l.fastGate.Store(false)
}

// With the gate open, a Get that leaves wakes no one and takes no lock.
func TestFastLeaveWithGateOpenIsQuiet(t *testing.T) {
	l := newTestLocks()
	rs := &l.stripes[0]
	g := l.fastOut.gen()
	l.fastOut.enter() // even with a waiter counted
	for i := 0; i < 1000; i++ {
		rs.fg.Add(1)
		l.fastLeave(rs)
	}
	l.fastOut.leave()
	if l.fastOut.gen() != g {
		t.Fatalf("a Get leaving with the gate open woke the waiters")
	}
}

// ---- the whole database ----

// Maintenance, Views, Syncs, WriteTxs, Gets and Puts together, each
// waiting for the others as it must, with nothing polling: all finish.
func TestNoPollingEverythingAtOnce(t *testing.T) {
	db, _ := openTestDB(t, &Config{BackgroundFlushInterval: time.Millisecond})
	for i := 0; i < 200; i++ {
		_, err := db.sess().Put(fmt.Sprintf("k%03d", i), []byte("v"), 0)
		panicOn(err)
	}
	dur := 3 * time.Second
	if testing.Short() {
		dur = 500 * time.Millisecond
	}
	deadline := time.Now().Add(dur)
	var wg sync.WaitGroup
	run := func(n int, f func(sess *SessionPerGoro, i int) error) {
		for g := 0; g < n; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				sess := db.NewSessionPerGoro()
				defer sess.Close()
				for i := g; time.Now().Before(deadline); i += n {
					panicOn(f(sess, i))
				}
			}(g)
		}
	}
	run(4, func(sess *SessionPerGoro, i int) error {
		_, _, _, _, err := sess.Get(fmt.Sprintf("k%03d", i%200))
		return err
	})
	run(3, func(sess *SessionPerGoro, i int) error {
		_, err := sess.Put(fmt.Sprintf("k%03d", i%200), []byte(fmt.Sprint(i)), 0)
		return err
	})
	run(2, func(sess *SessionPerGoro, i int) error {
		return sess.View(func(ro *ReadOnlyTx) error {
			if i%4 == 0 {
				time.Sleep(time.Millisecond) // a View that stays a while
			}
			return nil
		})
	})
	// An Update that finds a frozen memtable waiting for an open View,
	// and no room to rotate, fails with ErrMemoryFull rather than wait
	// for the View (GraceYield.tla, TFail).
	var updates, full atomic.Int64
	run(2, func(sess *SessionPerGoro, i int) error {
		err := sess.Update(func(rw *WriteTx) error {
			_, err := rw.Put(fmt.Sprintf("u%03d", i%50), []byte("u"), 0)
			return err
		})
		updates.Add(1)
		if errors.Is(err, ErrMemoryFull) {
			full.Add(1)
			return nil
		}
		return err
	})
	run(2, func(sess *SessionPerGoro, i int) error { return sess.Sync() })
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(dur + 60*time.Second):
		L := &db.topMutRW
		t.Fatalf("still running 60s after the deadline: a lost wakeup? grace waiters %v missed %v epoch %v doneE %v; readersIn %v flushClear %v admitted %v fastOut %v; gateWaiters %v flushWaiting %v flushAwaited %v",
			db.mvcc.gw.waiters.Load(), db.mvcc.missed.Load(), db.mvcc.epoch.Load(), db.mvcc.doneE.Load(),
			L.readersIn.waiters.Load(), L.flushClear.waiters.Load(), L.admitted.waiters.Load(), L.fastOut.waiters.Load(),
			L.gateWaiters.Load(), L.flushWaiting.Load(), L.flushAwaited.Load())
	}
	t.Logf("%v Updates, %v of them refused with ErrMemoryFull (a View open, no room to rotate)", updates.Load(), full.Load())
	if updates.Load() == full.Load() {
		t.Fatalf("every one of %v Updates was refused", updates.Load())
	}
}
