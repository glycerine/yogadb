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
//	viewTurn    the turnstile. A View passes through it. Anyone else on
//	            a slow path holds it until they have the lock they are
//	            waiting for, which keeps new Views out.
//	viewMu      guards viewCount.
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

	flushMu sync.Mutex
	writeMu sync.Mutex

	wsweepGate  sync.Mutex
	wstripes    []stripeMutex
	sweepGate   sync.Mutex
	stripes     []stripeMutex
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

	// onWritersStopped, if set, runs each time the writers have been
	// stopped (at the end of sweepW), before anyone relies on it.
	onWritersStopped func()
	// beforeWritersResume, if set, runs each time the writers are about
	// to be let go again (at the start of unsweepW).
	beforeWritersResume func()
	// beforeUnlock, if set, runs at the start of Unlock.
	beforeUnlock func()
}

// stripeMutex is a mutex alone on its cache line.
type stripeMutex struct {
	mu sync.Mutex
	_  [56]byte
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
	l.stripes = make([]stripeMutex, 2*w)
	l.stripeMask = uint32(2*w - 1)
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
	l.sweepGate.Lock()
	l.sweepPending.Store(true)
	for i := range l.stripes {
		l.stripes[i].mu.Lock()
	}
}

func (l *dbLocks) unsweepR() {
	for i := range l.stripes {
		l.stripes[i].mu.Unlock()
	}
	l.sweepPending.Store(false)
	l.sweepGate.Unlock()
}

// ---- point reads: Get, exact Find ----

// lockRead takes one read stripe and returns its index for unlockRead.
func (l *dbLocks) lockRead() uint32 {
	if l.sweepPending.Load() {
		l.sweepGate.Lock()
		l.sweepGate.Unlock()
	}
	i := rand.Uint32() & l.stripeMask
	for p := uint32(0); p < stripeProbes; p++ {
		j := (i + p) & l.stripeMask
		if l.stripes[j].mu.TryLock() {
			return j
		}
	}
	l.stripes[i].mu.Lock()
	return i
}

func (l *dbLocks) unlockRead(i uint32) {
	l.stripes[i].mu.Unlock()
}

// ---- writers: Put, Delete, Merge ----

// lockWrite takes one write stripe and returns its index for unlockWrite.
func (l *dbLocks) lockWrite() uint32 {
	i := rand.Uint32() & l.wstripeMask
	if !l.wsweepPending.Load() {
		for p := uint32(0); p < stripeProbes; p++ {
			j := (i + p) & l.wstripeMask
			if l.wstripes[j].mu.TryLock() {
				return j
			}
		}
	}
	// Rule T1: hold the turnstile while waiting, so that an open view
	// group drains instead of being kept open by Views that keep joining.
	l.viewTurn.Lock()
	l.wsweepGate.Lock()
	l.wsweepGate.Unlock()
	l.wstripes[i].mu.Lock()
	l.viewTurn.Unlock()
	return i
}

func (l *dbLocks) unlockWrite(i uint32) {
	l.wstripes[i].mu.Unlock()
}

// ---- Views ----

// waitNoFlushWaiting returns when the flusher is not waiting for flushMu.
func (l *dbLocks) waitNoFlushWaiting() {
	for spins := 0; l.flushWaiting.Load(); spins++ {
		if spins < 20 {
			runtime.Gosched()
		} else {
			time.Sleep(20 * time.Microsecond)
		}
	}
}

// lockView enters the view group. The first View in takes flushMu, writeMu
// and a write-stripe sweep on behalf of the group; the last one out
// releases them. Nothing changes any layer while the group is open, and
// point reads go on.
func (l *dbLocks) lockView() {
	for {
		l.waitNoFlushWaiting()
		l.viewTurn.Lock()
		l.viewTurn.Unlock()
		l.viewMu.Lock()
		if l.flushWaiting.Load() {
			l.viewMu.Unlock()
			continue
		}
		if l.viewCount > 0 {
			l.viewCount++
			l.viewMu.Unlock()
			return
		}
		l.flushMu.Lock()
		if l.flushWaiting.Load() {
			l.flushMu.Unlock()
			l.viewMu.Unlock()
			continue
		}
		l.writeMu.Lock()
		l.sweepW()
		l.viewCount = 1
		l.viewMu.Unlock()
		return
	}
}

// unlockView leaves the view group. The goroutine that releases the group's
// locks need not be the one that took them.
func (l *dbLocks) unlockView() {
	l.viewMu.Lock()
	l.viewCount--
	if l.viewCount == 0 {
		l.unsweepW()
		l.writeMu.Unlock()
		l.flushMu.Unlock()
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
	l.viewTurn.Lock()
	l.writeMu.Lock()
	l.viewTurn.Unlock()
	l.sweepW()
}

func (l *dbLocks) resumeWriters() {
	l.unsweepW()
	l.writeMu.Unlock()
}

// ---- maintenance ----

// Lock gives the caller the whole database to itself.
func (l *dbLocks) Lock() {
	for {
		l.waitNoFlushWaiting()
		l.viewTurn.Lock()
		l.flushMu.Lock()
		l.viewTurn.Unlock()
		if !l.flushWaiting.Load() {
			break
		}
		l.flushMu.Unlock()
	}
	l.writeMu.Lock()
	l.sweepW()
	l.sweepR()
}

// Unlock may be called by a goroutine other than the one that called Lock.
func (l *dbLocks) Unlock() {
	if l.beforeUnlock != nil {
		l.beforeUnlock()
	}
	l.unsweepR()
	l.unsweepW()
	l.writeMu.Unlock()
	l.flushMu.Unlock()
}

// ---- the flusher ----

// lockFlush takes flushMu ahead of any View or maintenance operation that
// has not been admitted yet.
func (l *dbLocks) lockFlush() {
	l.flushWaiting.Store(true)
	l.flushMu.Lock()
	l.flushWaiting.Store(false)
}

func (l *dbLocks) unlockFlush() {
	l.flushMu.Unlock()
}

// The holder of flushMu takes the rest of what Lock takes with
// lockStopWriters-like steps: writeMu and sweepW to stop the writers (for a
// rotation), then sweepR as well for the whole database.

func (l *dbLocks) flusherStopWriters() {
	l.writeMu.Lock()
	l.sweepW()
}

func (l *dbLocks) flusherResumeWriters() {
	l.unsweepW()
	l.writeMu.Unlock()
}

// RLock and RUnlock are the shared lock the code took before the new
// locking: a View.
func (l *dbLocks) RLock()   { l.lockView() }
func (l *dbLocks) RUnlock() { l.unlockView() }

// spinLock locks mu, which is held for a few tens of nanoseconds at a
// time. A goroutine that queued on such a mutex would sleep for far longer
// than the wait, and enough sleepers put a sync.Mutex into its hand-off
// mode, which makes every acquisition a wake-up. So try for a while first.
func spinLock(mu *sync.Mutex) {
	for i := 0; i < spinLockTries; i++ {
		if mu.TryLock() {
			return
		}
		for j := 0; j < spinLockPause; j++ {
		}
	}
	mu.Lock()
}

const (
	spinLockTries = 100
	spinLockPause = 30
)
