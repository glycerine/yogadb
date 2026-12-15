package yogadb

import (
	"math"
	"math/rand/v2"
	"sync/atomic"
	"time"
	"unsafe"
)

// The visibility watermark of MVCC.md, section 3.1.
//
// A concurrent writer holds one write stripe. Before it takes its HLC it
// stores, in its stripe's reservation slot, the clock as it reads it then
// (rule V1), so the reservation is below the HLC it gets. It clears the
// slot when its write is in the memtable (V2). visible is the minimum of
// the clock, read first, and every reservation, read one at a time,
// raised monotonically (V3). Every write with an HLC at or below visible
// is completely applied: a write still in flight either has its
// reservation read by the computation, or reserved after the clock was
// read, so its HLC is above it (scan_inv in formal/lean/NewLocking/MVCC.lean).
//
// A write returns only when visible has reached its HLC (V4, commitWait),
// so a snapshot taken at visible includes every write that has returned.
//
// Writers that hold the whole set of write stripes (a sweep: rotation,
// Batch commit, WriteTx, maintenance) have no concurrent writer to wait
// for: publishAllVisible raises visible to the clock when the sweep
// starts and again before it ends.
// hlcLatest, as a snapshot, reads the newest version of everything: for
// readers that exclude the writers, or see their own writes.
const hlcLatest = HLC(math.MaxInt64)

type mvccState struct {
	visible atomic.Int64
	_       [56]byte
	pend    []pendSlot // one per write stripe

	// Reader registration (MVCC.md, section 3.4). A reader counts itself
	// in rs[i].rc[epoch&1] and checks that the epoch has not moved; only
	// a grace period moves it. i is the reader's read stripe, which it
	// holds alone, so no two readers share a counter.
	epoch atomic.Uint64
	_     [56]byte
	rs    []readStripe

	// floor is at or below the watermark and the snapshot of every
	// registered reader (floor_ok in formal/lean/NewLocking/MVCC.lean).
	// A memtable drops a replaced version when a newer one, kept, is at
	// or below it (keyStable.setHV).
	floor atomic.Int64
	_     [56]byte

	// lagging: a writer kept a version because the floor was below it.
	// The next writer to see it set advances the grace period.
	lagging atomic.Bool
	_       [56]byte

	// nextGrace: no grace period starts before this time (UnixNano).
	// Every flip makes each reader reload the epoch, and may make one
	// count itself again, so they are spaced graceGap apart.
	nextGrace atomic.Int64
	_         [56]byte

	// graceBusy is held by whoever is advancing the grace period. It
	// guards graceOn and fcand.
	graceBusy atomic.Bool
	// graceOn: a grace period is under way: the epoch was flipped after
	// fcand was read, and the old parity's counters are draining.
	graceOn bool
	// fcand is the watermark read just before the grace period's flip.
	fcand int64
	// doneE is the epoch when the last grace period ended, of a flush or a
	// reclaim (doneE in formal/lean/NewLocking/MVCC.lean).
	doneE atomic.Uint64
	_     [56]byte

	// The wait for a grace period to end (graceWait, graceWaitReads;
	// formal/tla/GraceWake.tla). The waiter blocks, and is woken by
	// whoever may have let its next attempt get further:
	//   - a reader that brings its counter to zero (unregister, and
	//     register when it finds the epoch moved);
	//   - whoever lets graceBusy go, if a waiter found it held (missed);
	//   - a View or maintenance operation that starts waiting for
	//     flushMu, which the flusher stops for (dbLocks.awaitFlush).
	//
	// gw.waiters is read by every reader as it finishes, and written
	// only as a waiter comes and goes: it has its line to itself.
	gw waker
	_  [128 - unsafe.Sizeof(waker{})]byte

	// missed: a waiter found graceBusy held, and may block. Whoever lets
	// graceBusy go then wakes it (releaseGrace). The waiter sets it and
	// reads graceBusy again; the holder clears graceBusy and reads it.
	missed atomic.Bool

	// views counts the Views registered, by the parity of the epoch each
	// registered in. A View counts itself here before it counts itself
	// in rc, and uncounts here first: a waiter that must not wait for a
	// View (graceWaitReads) reads it after an attempt that found a
	// counter not zero, and so sees every View that counter may be
	// counting (GraceWake.tla: ViewCountFirst, ViewCheck).
	views [2]atomic.Int64

	// viewPatience, if not zero, is used for graceViewWait (tests).
	viewPatience time.Duration
}

// pendSlot is a write stripe's reservation, alone on its cache lines: it
// is written by the stripe's holder only.
type pendSlot struct {
	v atomic.Int64 // the reservation; 0 = none
	// w wakes the writers waiting for this reservation to go
	// (commitWait). Its count of them is on the line of v, which the
	// stripe's holder has: clear reads it there.
	w waker
	_ [128 - 8 - unsafe.Sizeof(waker{})]byte
}

func (m *mvccState) init(stripes int, rs []readStripe) {
	m.pend = make([]pendSlot, stripes)
	m.rs = rs
}

// newPrivateMVCC returns an MVCC state of its own, with one read stripe
// and no reader, for a memtable or sub-table used outside a database
// (tests, demo).
func newPrivateMVCC() *mvccState {
	mv := &mvccState{}
	mv.init(1, make([]readStripe, 1))
	return mv
}

// register counts a reader holding read stripe i, and returns the epoch
// it counted itself in, for unregister (rule R1: count, then re-check the
// epoch). Then, and only then, the reader takes its snapshot.
func (m *mvccState) register(i uint32) uint64 {
	for {
		e := m.epoch.Load()
		c := &m.rs[i].rc[e&1]
		c.Add(1)
		if m.epoch.Load() == e {
			return e
		}
		// A grace period flipped the epoch in between, and may have
		// read this counter already: count in the new parity. Whoever
		// waits for that grace period may have read it not zero.
		if c.Add(-1) == 0 {
			m.gw.wake()
		}
	}
}

// registerView is register for a View, which is counted in views as well,
// and there first.
func (m *mvccState) registerView(i uint32) uint64 {
	for {
		e := m.epoch.Load()
		v := &m.views[e&1]
		v.Add(1)
		c := &m.rs[i].rc[e&1]
		c.Add(1)
		if m.epoch.Load() == e {
			return e
		}
		if c.Add(-1) == 0 {
			m.gw.wake()
		}
		v.Add(-1)
	}
}

// beginSnapshot registers a long-lived reader (a View) and takes its
// snapshot: register, then read the watermark (MVCC.md, section 4.4). The
// reader holds no read stripe; it counts itself on a stripe's counter
// picked at random. endSnapshot undoes it.
func (db *FlexDB) beginSnapshot() (S HLC, i uint32, e uint64) {
	m := &db.mvcc
	i = rand.Uint32() & uint32(len(m.rs)-1)
	e = m.registerView(i)
	return db.visibleHLC(), i, e
}

func (db *FlexDB) endSnapshot(i uint32, e uint64) {
	db.mvcc.views[e&1].Add(-1)
	db.mvcc.unregister(i, e)
}

// unregister uncounts a reader that register counted at epoch e. If that
// empties its counter, and the epoch has moved since, a grace period may
// have been waiting for this reader: it wakes whoever waits for one. With
// the epoch where it was, no grace period waits for this counter (they
// wait for the other parity's), and a flusher waiting out a View is not
// woken by every Get.
func (m *mvccState) unregister(i uint32, e uint64) {
	if m.rs[i].rc[e&1].Add(-1) == 0 && m.gw.waiters.Load() != 0 && m.epoch.Load() != e {
		m.gw.wakeAll()
	}
}

// noteKept is for a writer that kept a replaced version because the floor
// was below it.
func (m *mvccState) noteKept() {
	if !m.lagging.Load() {
		m.lagging.Store(true)
	}
}

// advanceGrace moves the reclaim grace period on, if no one else is, and
// never waits (MVCC.md, section 3.2; fRStart, fRScan, fRDone in
// formal/lean/NewLocking/MVCC.lean):
//   - a grace period under way ends if every counter of the old parity
//     reads zero, and the floor rises to the watermark read before its
//     flip: every reader registered then has finished, and every reader
//     registered since took its snapshot after the flip;
//   - then, if the floor is below the watermark, a new one starts: read
//     the watermark, then flip the epoch.
//
// graceGap is the least time between the starts of two reclaim grace
// periods. The floor trails the writers by about this much.
const graceGap = 50 * time.Microsecond

func (m *mvccState) advanceGrace() {
	m.advanceGraceAt(time.Now().UnixNano())
}

// advanceGraceAt is advanceGrace for a caller that knows the time: now, in
// Unix nanoseconds. A writer passes its HLC, whose upper 48 bits are the
// time it was taken (to 65us), which saves a clock read on every Put while
// the floor lags.
func (m *mvccState) advanceGraceAt(now int64) {
	if now < m.nextGrace.Load() || !m.graceBusy.CompareAndSwap(false, true) {
		return
	}
	defer m.releaseGrace()
	if m.graceOn {
		if !m.drained() {
			return // a reader from before the flip: try later
		}
		m.endGrace()
	}
	v := m.visible.Load()
	if m.floor.Load() >= v {
		m.lagging.Store(false)
		return
	}
	m.flip()
	m.nextGrace.Store(now + int64(graceGap))
}

// The steps of a grace period. The caller holds graceBusy.

// flip starts a grace period: read the watermark, then flip the epoch
// (fFlip, fRStart).
func (m *mvccState) flip() {
	m.fcand = m.visible.Load()
	m.epoch.Add(1)
	m.graceOn = true
}

// drained reports that every counter of the old parity reads zero, read
// one at a time (fScan, fRScan).
func (m *mvccState) drained() bool {
	par := (m.epoch.Load() - 1) & 1
	for i := range m.rs {
		if m.rs[i].rc[par].Load() != 0 {
			return false
		}
	}
	return true
}

// endGrace ends the grace period: every reader registered before the flip
// is gone (fWaitDone, fRDone).
func (m *mvccState) endGrace() {
	m.graceOn = false
	if m.fcand > m.floor.Load() {
		m.floor.Store(m.fcand)
	}
	m.doneE.Store(m.epoch.Load())
}

// releaseGrace lets graceBusy go, and wakes the waiters if one of them
// found it held: the store, then the read of missed, as the waiter stores
// missed, then reads graceBusy.
func (m *mvccState) releaseGrace() {
	m.graceBusy.Store(false)
	if m.missed.Load() && m.missed.Swap(false) {
		m.gw.wake()
	}
}

// flushGrace is a whole grace period (MVCC.md 4.7, rule G2): it returns
// when one begun after the call has ended, so every reader registered
// before the call has finished. It waits for readers only, Views among
// them, and never for writers.
func (m *mvccState) flushGrace() {
	m.graceWait(m.epoch.Load(), nil)
	m.nextGrace.Store(time.Now().UnixNano() + int64(graceGap))
}

// graceEndedSince reports whether a grace period begun after epoch e has
// ended, running, without waiting, as much of one as it can: a dropped
// memtable whose drop read e may then be reused (reuse_safe).
func (m *mvccState) graceEndedSince(e uint64) bool {
	done, _ := m.graceTry(e)
	return done
}

// graceTry is graceEndedSince. busy: it could not look, because someone
// else holds graceBusy.
func (m *mvccState) graceTry(e uint64) (done, busy bool) {
	if m.doneE.Load() > e {
		return true, false
	}
	if !m.graceBusy.CompareAndSwap(false, true) {
		return false, true
	}
	defer m.releaseGrace()
	if m.graceOn {
		if !m.drained() {
			return m.doneE.Load() > e, false
		}
		m.endGrace()
		if m.doneE.Load() > e {
			return true, false
		}
	}
	m.flip()
	if m.drained() {
		m.endGrace()
	}
	return m.doneE.Load() > e, false
}

// graceWait is the flusher's wait for its grace period (MVCC.md 4.7, rule
// G2): it returns true when a grace period begun after epoch e has ended,
// so that every reader registered at or before e has finished, Views among
// them; or false as soon as stop, if not nil, says to stop waiting. The
// flusher's stop is a View or maintenance operation waiting for flushMu:
// a View may stay open as long as its caller likes, and its caller may be
// waiting for that operation (GraceYield.tla).
//
// It blocks until woken (the waker gw): it does not poll.
func (m *mvccState) graceWait(e uint64, stop func() bool) bool {
	return m.graceWaitIn(e, stop, false)
}

// graceWaitReads is graceWait for a caller that must not wait long for a
// View: it holds a lock someone in a View may need (the writers stopped,
// or flushMu taken ahead of them). It returns true when the grace period
// has ended. It waits for the point reads under way (a Get, an exact
// Find), which wait for no one and are gone in a moment. For a View it
// has patience of graceViewWait, no more, and then returns false: a View
// may stay open as long as its caller likes, and that caller may be
// waiting for a writer.
//
// That bound is a timer, the one use of the clock in a wait here. Nothing
// needs it to make progress: the waiter is blocked, and woken by the View
// closing, as soon as it does, whether or not the clock moves. The timer
// only ends its patience with a View that stays. (Where the clock cannot
// move, in a synctest bubble with a goroutine waiting for a mutex, the
// wait is for the View to close.) With no bound an Update begun while a
// View was open would be refused whenever the frozen memtable still
// waited for that View, however briefly the View stayed: nearly every
// one, with Views and Updates in a loop.
//
// A View is in the way if it is counted in e's parity; or, while the
// epoch is still e, in the other: the grace period that began before e
// has not ended, and must before the next one starts. Every other View
// registered after the flip that follows e.
func (m *mvccState) graceWaitReads(e uint64) bool {
	return m.graceWaitIn(e, nil, true)
}

// graceViewWait is how long graceWaitReads waits for a View in its way:
// about what the polling it replaces came to (100 tries, half of them
// 20us sleeps).
const graceViewWait = 2 * time.Millisecond

func (m *mvccState) viewInWay(e uint64) bool {
	return m.views[e&1].Load() != 0 ||
		(m.epoch.Load() == e && m.views[(e+1)&1].Load() != 0)
}

// graceWaitIn is the waiter of formal/tla/GraceWake.tla: counted (WStart),
// it reads the generation (WPrep), tries (WTry to WSwap), and after a try
// that failed asks whether to stop (WCheck), says so if graceBusy was why
// and looks at it again (WMissed, WBusyAgain), and blocks until the
// generation moves (WBlock). briefViews: a View in the way is waited for
// graceViewWait at most (WArm, STimeout).
func (m *mvccState) graceWaitIn(e uint64, stop func() bool, briefViews bool) bool {
	if done, _ := m.graceTry(e); done {
		return true
	}
	m.gw.enter()
	defer m.gw.leave()
	var patience *time.Timer
	var out *atomic.Bool // patience has run out
	for {
		g := m.gw.gen()
		done, busy := m.graceTry(e)
		if done {
			return true
		}
		if stop != nil && stop() {
			return false
		}
		if briefViews && m.viewInWay(e) {
			if patience == nil {
				// The timer sets out, then wakes: the store, then
				// the wake, as every changer. It is armed after g
				// was read, so its wake ends the block below.
				out = new(atomic.Bool)
				d := graceViewWait
				if m.viewPatience != 0 {
					d = m.viewPatience
				}
				patience = time.AfterFunc(d, func() {
					out.Store(true)
					m.gw.wakeAll()
				})
				defer patience.Stop()
			} else if out.Load() {
				return false
			}
		}
		if busy {
			// Whoever holds graceBusy may be ending the grace period
			// we wait for, and no reader's leaving would tell us:
			// ask to be woken when it lets go. If it has already, it
			// did not see the request: try again.
			m.missed.Store(true)
			if !m.graceBusy.Load() {
				continue
			}
		}
		m.gw.block(g)
	}
}

func (m *mvccState) reserve(w uint32, at HLC) {
	m.pend[w].v.Store(int64(at))
}

// clear ends the stripe's reservation, and wakes the writers waiting for
// it to go (commitWait): the store, then the wake.
func (m *mvccState) clear(w uint32) {
	s := &m.pend[w]
	s.v.Store(0)
	s.w.wake()
}

// raise moves visible up to v, never down.
func (m *mvccState) raise(v int64) {
	for {
		cur := m.visible.Load()
		if v <= cur || m.visible.CompareAndSwap(cur, v) {
			return
		}
	}
}

// visibleHLC is the watermark: every write at or below it is applied.
func (db *FlexDB) visibleHLC() HLC {
	return HLC(db.mvcc.visible.Load())
}

// publishVisible computes the watermark from the clock and the
// reservations, and raises visible to it.
func (db *FlexDB) publishVisible() {
	t := int64(db.hlc.Aload()) // first: see the type's comment
	for i := range db.mvcc.pend {
		if p := db.mvcc.pend[i].v.Load(); p != 0 && p < t {
			t = p
		}
	}
	db.mvcc.raise(t)
}

// publishAllVisible raises visible to the clock. Only for a caller that
// knows no write is in flight: one that holds every write stripe.
func (db *FlexDB) publishAllVisible() {
	db.mvcc.raise(int64(db.hlc.Aload()))
}

// commitWait returns once visible covers h (rule V4). The caller wrote at
// h and has cleared its reservation. It waits for writers only: those that
// reserved before h was taken and are still applying.
//
// It reads each reservation slot once, after h was taken, and waits for
// each slot it finds holding a reservation below h to change. Then every
// write at or below h is in, and visible goes up to h:
//   - a writer with an HLC at or below h reserved before h was taken, so
//     the read found its reservation, below h, unless it had finished;
//   - a reservation made after h was taken is the clock then, at or above
//     h, so a slot found below h that changes has been cleared, or holds a
//     later writer's reservation, and either way that writer is done.
//
// So the wait reads only the slots of the writers it waits for, each owned
// by one writer, and nothing every writer writes.
//
// It waits blocked, on the slot's own waker: the writer that clears the
// slot wakes it (clear). It does not spin and does not yield.
func (db *FlexDB) commitWait(h HLC) {
	m := &db.mvcc
	if HLC(m.visible.Load()) >= h {
		return
	}
	for i := range m.pend {
		s := &m.pend[i]
		p := s.v.Load()
		if p == 0 || HLC(p) >= h {
			continue
		}
		s.w.wait(func() bool { return s.v.Load() != p })
		if HLC(m.visible.Load()) >= h {
			return // another writer showed it
		}
	}
	m.raise(int64(h))
}
