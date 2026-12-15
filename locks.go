package yogadb

import (
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// dbLocks is the locking of NEW_LOCKING.md, section 4. It replaces one
// sync.RWMutex that every operation went through.
//
// Rank, lowest first. A goroutine acquires a lock only if its rank is above
// every lock it holds (the one exception is unlockView, rule L5):
//
//	viewTurn    the turnstile. A View passes through it. Maintenance
//	            holds it until the view group has closed, which keeps
//	            new Views out.
//	viewMu      guards viewCount.
//	viewGate    held by an open view group (its first View takes it, its
//	            last lets it go), and by maintenance: it keeps them apart
//	            (MVCC.md, step 3c). The flusher takes it only when it
//	            has a maintenance operation's work to do
//	            (doFlushExclusive), never on a tick with nothing to
//	            flush (flushExclusiveIdle).
//	flushMu     the right to change the frozen memtable and FlexSpace.
//	writeMu     the right to stop all writers.
//	wsweepGate  held for the length of a write-stripe sweep.
//	wstripes    a writer holds one for the length of its write. A sweep
//	            holds all of them.
//	sweepGate   held for the length of a read-stripe sweep.
//	stripes     a point read holds one. A sweep holds all of them.
//
// Below these come the memtable's sub-table mutexes and then the leaf
// mutexes (MEMWAL, VLOG, interval-cache partitions).
//
// What each kind of operation takes is section 5 of NEW_LOCKING.md; the
// methods below are that table.
type dbLocks struct {
	viewTurn  sync.Mutex
	viewMu    sync.Mutex
	viewCount int // open Views; guarded by viewMu
	viewGate  sync.Mutex

	flushMu sync.Mutex
	writeMu sync.Mutex

	wsweepGate  sync.Mutex
	wstripes    []stripeMutex
	sweepGate   sync.Mutex
	stripes     []readStripe
	stripeMask  uint32
	wstripeMask uint32

	// Set by a sweeper before it starts on the stripes and cleared when
	// it has released them. A goroutine that sees one waits at the
	// matching gate before it picks a stripe; without this a sweep could
	// be overtaken forever (formal/tla/StripedLock.tla).
	wsweepPending atomic.Bool
	sweepPending  atomic.Bool

	// Set by the flusher while it waits for flushMu. While it is set no
	// View opens or joins a group and no maintenance operation takes
	// flushMu, so the flush runs next.
	flushWaiting atomic.Bool

	// gateWaiters counts the readers that found a sweep of the read
	// stripes announced and have not yet got their stripe. Rule R1: no
	// sweep of the read stripes starts while it is not zero. A reader
	// let go at the end of a sweep needs longer to wake than a sweeper
	// needs to start the next sweep, and without this rule only the
	// mutex's own fairness, which in Go takes a millisecond to act, gets
	// that reader in (formal/tla/StripedLock.tla).
	gateWaiters atomic.Int32

	// flushAwaited counts Views and maintenance operations waiting for
	// flushMu. The flusher reads it between chunks, and lets flushMu go
	// to them (yieldFlush).
	flushAwaited atomic.Int32

	// flushWake wakes the flusher from its pause between chunks when a
	// View or maintenance operation starts waiting for flushMu
	// (awaitFlush, flusherPause; FPause in formal/tla/NewLocking.tla).
	flushWake chan struct{}

	// flushAdmits counts the Views and maintenance operations admitted to
	// flushMu. The flusher, having let flushMu go, waits for it to change.
	flushAdmits atomic.Uint64

	// onWritersStopped, if set, runs each time the writers have been
	// stopped (at the end of sweepW), before anyone relies on it.
	onWritersStopped func()
	// beforeWritersResume, if set, runs each time the writers are about
	// to be let go again (at the start of unsweepW).
	beforeWritersResume func()
	// beforeUnlock, if set, runs at the start of Unlock.
	beforeUnlock func()
	// beforeUnsweepR, if set, runs at the start of unsweepR: whoever
	// swept may have changed the lower layer, and publishes it.
	beforeUnsweepR func()

	// lowerGen counts the sweeps of the read stripes (unsweepR).
	lowerGen atomic.Uint64

	// fastGate sends the Gets that hold no stripe (getFast) to the
	// striped path: set by Lock, which then waits for those under way
	// (every fg zero) before it sweeps, and cleared by Unlock once the
	// lower layer is published.
	fastGate atomic.Bool

	// The waits of this file block until woken (wake.go): none polls.
	// Each waker is for one condition, and whoever makes it true wakes:
	//
	//	readersIn   gateWaiters is zero        lockRead (readerIn)
	//	flushClear  flushWaiting is clear      lockFlush, lockFlushAhead
	//	admitted    flushAdmits has moved      admit
	//	fastOut     every fg is zero           fastLeave
	readersIn  waker
	flushClear waker
	admitted   waker
	fastOut    waker

	// heldW, heldR: the holder of flushMu has stopped the writers
	// (flusherStopWriters), has swept the read stripes (sweepR). For
	// releaseFlushAfterPanic. Only the holder of flushMu sweeps the read
	// stripes (rule L2) or calls flusherStopWriters, so flushMu guards
	// both.
	heldW, heldR bool

	// graceWake is the grace period's waker (mvccState.gw): the flusher
	// waiting out the readers stops for a View or maintenance operation
	// that starts waiting for flushMu (awaitFlush; GraceWake.tla, TWake).
	graceWake *waker
}

// stripeMutex is a mutex alone on its cache line.
type stripeMutex struct {
	mu sync.Mutex
	_  [56]byte
}

// readStripe is a read stripe, with the counters a reader holding it
// registers in (MVCC.md, section 3.4), on the one cache line: a Get takes
// a stripe at random, and finds its counter on the line it has just
// taken. The slice of them is a power-of-two size of at least 1 KB, so Go
// allocates it aligned to its size class, which is a multiple of 64.
type readStripe struct {
	mu sync.Mutex
	rc [2]atomic.Int64 // reader counts, by epoch parity
	// vis is a watermark a reader of this stripe has read: at or below
	// the watermark now.
	vis atomic.Int64
	// fg counts the Gets in getFast that count themselves here
	// (fastGate).
	fg atomic.Int64
	_  [24]byte
}

func (l *dbLocks) init() {
	// A reader can hold its stripe through a disk read, so there are
	// enough read stripes that a few probes nearly always find a free
	// one. A writer holds its stripe for microseconds, and every View,
	// ordered Find and rotation sweeps the write stripes, so there are
	// fewer of those.
	w := 8
	for w < runtime.GOMAXPROCS(0) {
		w <<= 1
	}
	l.wstripes = make([]stripeMutex, w)
	l.wstripeMask = uint32(w - 1)
	l.stripes = make([]readStripe, 2*w)
	l.stripeMask = uint32(2*w - 1)
	l.flushWake = make(chan struct{}, 1)
}

// awaitFlush counts the caller among those waiting for flushMu, and
// wakes the flusher if it is pausing between chunks, so that it lets
// flushMu go now rather than after its pause and another chunk.
func (l *dbLocks) awaitFlush() {
	l.flushAwaited.Add(1)
	select {
	case l.flushWake <- struct{}{}:
	default:
	}
	// And if it is waiting out the readers in its grace period.
	if l.graceWake != nil {
		l.graceWake.wake()
	}
}

// flushIsAwaited: a View or maintenance operation waits for flushMu.
func (l *dbLocks) flushIsAwaited() bool { return l.flushAwaited.Load() > 0 }

// admit counts a View or maintenance operation admitted to flushMu, and
// wakes the flusher that let flushMu go to it (yieldFlush).
func (l *dbLocks) admit() {
	l.flushAdmits.Add(1)
	l.admitted.wake()
}

// flusherPause is the flusher's pause between chunks, the readers'
// turn: it holds flushMu and nothing else for up to d, and ends early
// once a View or maintenance operation waits for flushMu.
func (l *dbLocks) flusherPause(d time.Duration) {
	// A wake left over from a waiter already let in must not cut this
	// pause short; one that comes after this check does.
	select {
	case <-l.flushWake:
	default:
	}
	if l.flushAwaited.Load() > 0 || d <= 0 {
		return
	}
	t := time.NewTimer(d)
	select {
	case <-t.C:
	case <-l.flushWake:
		t.Stop()
	}
}

// stripeProbes is how many stripes a goroutine tries before it waits.
const stripeProbes = 4

// ---- sweeps ----

// sweepW stops every writer. Only the holder of writeMu calls it (rule L2).
func (l *dbLocks) sweepW() {
	l.wsweepGate.Lock()
	l.wsweepPending.Store(true)
	for i := range l.wstripes {
		l.wstripes[i].mu.Lock()
	}
	if l.onWritersStopped != nil {
		l.onWritersStopped()
	}
}

func (l *dbLocks) unsweepW() {
	if l.beforeWritersResume != nil {
		l.beforeWritersResume()
	}
	for i := range l.wstripes {
		l.wstripes[i].mu.Unlock()
	}
	l.wsweepPending.Store(false)
	l.wsweepGate.Unlock()
}

// sweepR stops every point read. Only the holder of flushMu calls it
// (rule L2).
func (l *dbLocks) sweepR() {
	l.waitReadersIn()
	l.sweepGate.Lock()
	l.sweepPending.Store(true)
	for i := range l.stripes {
		l.stripes[i].mu.Lock()
	}
	l.heldR = true
}

// sweepRSawReaders is sweepR for the flusher, which wants to know whether
// any reader was in its way: it reports whether a stripe was held.
func (l *dbLocks) sweepRSawReaders() (readers bool) {
	l.waitReadersIn()
	l.sweepGate.Lock()
	l.sweepPending.Store(true)
	for i := range l.stripes {
		if !l.stripes[i].mu.TryLock() {
			readers = true
			l.stripes[i].mu.Lock()
		}
	}
	l.heldR = true
	return readers
}

// flusherMayPause is for the flusher to call at the end of a chunk, with
// the read stripes still held. A background flush is in nobody's way but
// the readers', a chunk at a time. Rule R1 lets each reader that a chunk
// held up take one stripe before the next chunk, and that is one read for
// each chunk. So when its chunk held readers up, and nobody is waiting
// for the flush to be over, the flusher leaves the readers a turn as long
// as the chunk before its next one. Between chunks it holds flushMu and
// nothing else, so the wait is in nobody's way (BetweenChunks in
// formal/tla/NewLocking.tla). sawReaders is what sweepRSawReaders
// returned.
func (l *dbLocks) flusherMayPause(sawReaders bool) bool {
	return (sawReaders || l.gateWaiters.Load() > 0) && l.flushAwaited.Load() == 0
}

func (l *dbLocks) unsweepR() {
	if l.beforeUnsweepR != nil {
		l.beforeUnsweepR()
	}
	// Whoever swept may have changed the lower layer: a View's iterator
	// that finds lowerGen moved re-seeks its lower-layer cursor (MVCC.md,
	// step 3c). Bumped before the stripes go, so a reader that takes one
	// sees it.
	l.lowerGen.Add(1)
	l.releaseR()
}

// releaseR lets the read stripes go, and nothing more.
func (l *dbLocks) releaseR() {
	l.heldR = false
	for i := range l.stripes {
		l.stripes[i].mu.Unlock()
	}
	l.sweepPending.Store(false)
	l.sweepGate.Unlock()
}

// ---- point reads: Get, exact Find ----

// lockRead takes one read stripe and returns its index for unlockRead.
func (l *dbLocks) lockRead() uint32 {
	// A reader that finds a sweep announced registers, and stays
	// registered until it has its stripe (R1).
	heldUp := l.sweepPending.Load()
	if heldUp {
		l.gateWaiters.Add(1)
		l.sweepGate.Lock()
		l.sweepGate.Unlock()
	}
	// The stripe of the P we run on: there are at least as many stripes
	// as Ps, so its line stays in this core's cache from one read to
	// the next. A random one would be in another core's.
	i := procHint() & l.stripeMask
	for p := uint32(0); p < 2*stripeProbes; p++ {
		j := (i + p) & l.stripeMask
		if p >= stripeProbes {
			// As in lockWrite: held stripes gather around Ps.
			j = rand.Uint32() & l.stripeMask
		}
		if l.stripes[j].mu.TryLock() {
			if heldUp {
				l.readerIn()
			}
			return j
		}
	}
	l.stripes[i].mu.Lock()
	if heldUp {
		l.readerIn()
	}
	return i
}

// readerIn is for a reader that a sweep held up, once it has its stripe:
// it is no longer counted, and the last of them wakes the sweeper waiting
// for them (waitReadersIn).
func (l *dbLocks) readerIn() {
	if l.gateWaiters.Add(-1) == 0 {
		l.readersIn.wake()
	}
}

// waitReadersIn is rule R1, for a sweeper of the read stripes before it
// locks the gate: the readers that the last sweep held up go first. None
// registers while no sweep is announced, so the wait is for those readers
// to take a stripe each and no longer.
func (l *dbLocks) waitReadersIn() {
	l.readersIn.wait(func() bool { return l.gateWaiters.Load() <= 0 })
}

func (l *dbLocks) unlockRead(i uint32) {
	l.stripes[i].mu.Unlock()
}

// ---- writers: Put, Delete, Merge ----

// lockWrite takes one write stripe and returns its index for unlockWrite.
func (l *dbLocks) lockWrite() uint32 {
	i := procHint() & l.wstripeMask
	if !l.wsweepPending.Load() {
		for p := uint32(0); p < stripeProbes; p++ {
			j := (i + p) & l.wstripeMask
			if l.wstripes[j].mu.TryLock() {
				return j
			}
		}
		// Stripes held through a wait (a Merge's VLOG fsync) gather
		// around the Ps their holders ran on, as the goroutines that
		// take over those Ps get the same hint: look elsewhere before
		// waiting.
		for p := uint32(0); p < stripeProbes; p++ {
			j := rand.Uint32() & l.wstripeMask
			if l.wstripes[j].mu.TryLock() {
				return j
			}
		}
	}
	// No writer takes the turnstile while it waits (rule T1 of
	// NEW_LOCKING.md is gone): the view group holds viewGate only, which
	// no writer takes, so a writer waits for no View, and a View opens
	// while writers wait, whatever they wait for (ViewGate.tla,
	// ViewWaitsOnlyForMaint; TestViewOpensWhileWritersWait). Holding
	// the turnstile would only make the Views wait for whoever this
	// writer waits for: a WriteTx, for its whole length. Maintenance,
	// which does wait for the group, holds it (Lock).
	l.wsweepGate.Lock()
	l.wsweepGate.Unlock()
	l.wstripes[i].mu.Lock()
	return i
}

func (l *dbLocks) unlockWrite(i uint32) {
	l.wstripes[i].mu.Unlock()
}

// ---- Views ----

// waitNoFlushWaiting returns when the flusher is not waiting for flushMu.
func (l *dbLocks) waitNoFlushWaiting() {
	l.flushClear.wait(func() bool { return !l.flushWaiting.Load() })
}

// lockView enters the view group. The first View in takes viewGate on
// behalf of the group, and the last one out lets it go: no maintenance
// runs while the group is open. Writers, point reads, rotations, installs
// and drops go on: a View reads at its snapshot (MVCC.md, step 3c).
func (l *dbLocks) lockView() {
	l.viewTurn.Lock()
	l.viewTurn.Unlock()
	l.viewMu.Lock()
	if l.viewCount == 0 {
		l.viewGate.Lock()
	}
	l.viewCount++
	l.viewMu.Unlock()
}

// rejoinView joins the view group for a goroutine that is in it already:
// its session has a View open (SESSIONS.md 4.4). The group cannot be
// empty, so viewGate is the group's, and the turnstile is not passed: a
// maintenance call waiting at it for this goroutine's open View holds it,
// and lockView would wait for that call, which waits for this goroutine
// (D-9). ViewGate.tla checks it: VRejoin, NMu, ViewGate_Live_nested.cfg.
// It is left by unlockView.
func (l *dbLocks) rejoinView() {
	l.viewMu.Lock()
	if l.viewCount == 0 {
		l.viewMu.Unlock()
		panic("yogadb: rejoinView with no view group")
	}
	l.viewCount++
	l.viewMu.Unlock()
}

// unlockView leaves the view group. The goroutine that releases the group's
// locks need not be the one that took them.
func (l *dbLocks) unlockView() {
	l.viewMu.Lock()
	l.viewCount--
	if l.viewCount == 0 {
		l.viewGate.Unlock()
	}
	l.viewMu.Unlock()
}

// ---- ordered Find, Len, Batch commit ----

// lockStopWriters stops the writers and takes one read stripe, whose index
// it returns for unlockStopWriters. The holder may read every layer and
// write the active memtable. A flush can run between its chunks.
func (l *dbLocks) lockStopWriters() uint32 {
	l.stopWriters()
	return l.lockRead()
}

func (l *dbLocks) unlockStopWriters(i uint32) {
	l.unlockRead(i)
	l.resumeWriters()
}

// stopWriters stops the writers and nothing else. The holder may write the
// active memtable's MEMWAL buffer to its file.
func (l *dbLocks) stopWriters() {
	l.writeMu.Lock()
	l.sweepW()
}

func (l *dbLocks) resumeWriters() {
	l.unsweepW()
	l.writeMu.Unlock()
}

// ---- maintenance ----

// Lock gives the caller the whole database to itself.
func (l *dbLocks) Lock() {
	gate := false
	for {
		l.waitNoFlushWaiting()
		if !gate {
			// Wait for the open view group to close, keeping new
			// Views out at the turnstile. Once we hold viewGate it
			// keeps them out itself, and the turnstile, which ranks
			// below it, is not taken again: a goroutine holding the
			// turnstile may be waiting for viewGate.
			l.viewTurn.Lock()
			l.viewGate.Lock()
			gate = true
			l.awaitFlush()
			l.flushMu.Lock()
			l.flushAwaited.Add(-1)
			l.viewTurn.Unlock()
		} else {
			l.awaitFlush()
			l.flushMu.Lock()
			l.flushAwaited.Add(-1)
		}
		if !l.flushWaiting.Load() {
			l.admit()
			break
		}
		l.flushMu.Unlock()
	}
	l.writeMu.Lock()
	l.sweepW()
	l.closeFastGate()
	l.sweepR()
}

// closeFastGate keeps new Gets out of getFast and waits for those in it.
// A Get counts itself, then reads the gate; this sets the gate, then
// reads the counts. One that brings its count to zero with the gate set
// wakes it (fastLeave).
func (l *dbLocks) closeFastGate() {
	l.fastGate.Store(true)
	l.fastOut.wait(func() bool {
		for i := range l.stripes {
			if l.stripes[i].fg.Load() != 0 {
				return false
			}
		}
		return true
	})
}

// fastLeave uncounts a caller that counted itself in rs.fg, whether it
// then found the gate set or went through it. The last one out of a
// stripe, with the gate set, wakes whoever set it: it reads the gate
// after its decrement, as closeFastGate reads the counts after setting
// the gate, so one of the two sees the other.
func (l *dbLocks) fastLeave(rs *readStripe) {
	if rs.fg.Add(-1) == 0 && l.fastGate.Load() {
		l.fastOut.wake()
	}
}

// Unlock may be called by a goroutine other than the one that called Lock.
func (l *dbLocks) Unlock() {
	if l.beforeUnlock != nil {
		l.beforeUnlock()
	}
	l.unsweepR()
	l.fastGate.Store(false)
	l.unsweepW()
	l.writeMu.Unlock()
	l.flushMu.Unlock()
	l.viewGate.Unlock()
}

// ---- the flusher ----

// lockFlush takes flushMu ahead of any View or maintenance operation that
// has not been admitted yet.
func (l *dbLocks) lockFlush() {
	l.flushWaiting.Store(true)
	l.flushMu.Lock()
	l.flushWaiting.Store(false)
	l.flushClear.wake()
}

func (l *dbLocks) unlockFlush() {
	l.flushMu.Unlock()
}

// lockFlushWaiter takes flushMu as a View or maintenance operation does:
// counted in flushAwaited, so that a flusher holding it lets it go between
// chunks or in its grace period (yieldFlush), and behind a flusher that
// wants it back. A WriteTx begun with a View open takes it so: the
// flusher may be waiting for that View (GraceYield.tla).
//
// It counts itself before it waits for flushWaiting to clear, not after.
// flushWaiting is set by whoever waits in lockFlush, not by the flusher
// alone: a Sync queued behind a flusher that is waiting out a View keeps
// it set until that View closes. A caller that waited for it first was
// not counted, so that flusher never let it in: an Update begun while
// that View was open waited for it to close, which it might never do
// while its goroutine waited for the Update (ViewGate.tla, TxBegins;
// TestUpdateWhileViewOpenWithSyncWaiting). Counted, it makes the flusher let
// flushMu go; whoever set flushWaiting then gets flushMu and clears it.
func (l *dbLocks) lockFlushWaiter() {
	for {
		l.awaitFlush()
		l.waitNoFlushWaiting()
		l.flushMu.Lock()
		l.flushAwaited.Add(-1)
		if !l.flushWaiting.Load() {
			l.admit()
			return
		}
		l.flushMu.Unlock()
	}
}

// lockFlushAhead takes flushMu as lockFlush does, ahead of any View or
// maintenance operation not admitted yet, and counted in flushAwaited as
// lockFlushWaiter is, so that a flusher holding flushMu in its grace
// period or between chunks lets it go (yieldFlush), which it does for a
// counted waiter only. Sync takes it so. Counted, and behind whoever
// wanted flushMu by lockFlush (08e7850), it gave way to every WriteTx
// begin that came while it waited: against four goroutines in a loop of
// Updates a Sync took 32ms on average where it had taken 10ms
// (TestSyncNotPassedByLaterLockFlush).
func (l *dbLocks) lockFlushAhead() {
	l.awaitFlush()
	l.flushWaiting.Store(true)
	l.flushMu.Lock()
	l.flushWaiting.Store(false)
	l.flushClear.wake()
	l.flushAwaited.Add(-1)
	l.admit()
}

// yieldFlush lets flushMu go, between two chunks of a flush, to the View
// or maintenance operation waiting for it. Holding nothing, it waits until
// one has been admitted, and then takes flushMu back ahead of any that has
// not (FYield in formal/tla/NewLocking.tla). The caller has seen
// flushAwaited above zero while holding flushMu. A waiter it counted is
// admitted when it gets flushMu with flushWaiting clear. flushWaiting is
// not ours here: it is set while another caller of lockFlush (a Sync, a
// WriteTx begun with no View open) waits for flushMu, which that caller
// now gets, and clears it.
func (l *dbLocks) yieldFlush() {
	admits := l.flushAdmits.Load()
	l.flushMu.Unlock()
	l.admitted.wait(func() bool { return l.flushAdmits.Load() != admits })
	l.lockFlush()
}

// The holder of flushMu takes the rest of what Lock takes with
// lockStopWriters-like steps: writeMu and sweepW to stop the writers (for a
// rotation), then sweepR as well for the whole database.

func (l *dbLocks) flusherStopWriters() {
	l.writeMu.Lock()
	l.sweepW()
	l.heldW = true
}

func (l *dbLocks) flusherResumeWriters() {
	l.heldW = false
	l.unsweepW()
	l.writeMu.Unlock()
}

// releaseFlushAfterPanic is for the holder of flushMu whose work has
// panicked, before the panic goes on: it lets go flushMu and whatever it
// took as its holder, the read stripes and the writers. A panic that
// left them locked would leave everyone who came after waiting for
// locks that nobody holds: Close first of all.
//
// It runs none of the hooks that publish what the holder did
// (beforeUnsweepR, beforeWritersResume): the holder did not finish it.
// The database has failed by then (FlexDB.failStop), and whoever gets
// these locks next looks at that before anything else.
func (l *dbLocks) releaseFlushAfterPanic() {
	if l.heldR {
		l.releaseR()
	}
	if l.heldW {
		l.heldW = false
		for i := range l.wstripes {
			l.wstripes[i].mu.Unlock()
		}
		l.wsweepPending.Store(false)
		l.wsweepGate.Unlock()
		l.writeMu.Unlock()
	}
	l.flushMu.Unlock()
}

// RLock and RUnlock are the shared lock the code took before the new
// locking: a View.
func (l *dbLocks) RLock()   { l.lockView() }
func (l *dbLocks) RUnlock() { l.unlockView() }
