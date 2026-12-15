package yogadb

import (
	"math"
	"math/rand/v2"
	"runtime"
	"sync/atomic"
	"time"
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
	pend    []paddedInt64 // one per write stripe; 0 = none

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
}

type paddedInt64 struct {
	v atomic.Int64
	_ [56]byte
}

func (m *mvccState) init(stripes int, rs []readStripe) {
	m.pend = make([]paddedInt64, stripes)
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
		// read this counter already: count in the new parity.
		c.Add(-1)
	}
}

// beginSnapshot registers a long-lived reader (a View) and takes its
// snapshot: register, then read the watermark (MVCC.md, section 4.4). The
// reader holds no read stripe; it counts itself on a stripe's counter
// picked at random. endSnapshot undoes it.
func (db *FlexDB) beginSnapshot() (S HLC, i uint32, e uint64) {
	m := &db.mvcc
	i = rand.Uint32() & uint32(len(m.rs)-1)
	e = m.register(i)
	return db.visibleHLC(), i, e
}

func (db *FlexDB) endSnapshot(i uint32, e uint64) {
	db.mvcc.unregister(i, e)
}

func (m *mvccState) unregister(i uint32, e uint64) {
	m.rs[i].rc[e&1].Add(-1)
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
	defer m.graceBusy.Store(false)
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

// flushGrace is the flusher's grace period (MVCC.md 4.7, rule G2): after
// a rotation, before the frozen memtable's install begins, it flips the
// epoch and waits for every reader registered before the flip to finish.
// Every reader registered after it has a snapshot covering the frozen
// memtable (G1), and so finds each of its keys there, before the lower
// layer it changes (grace_cur, grace_all). A reclaim grace period in
// progress is ended first: grace periods are one at a time. It waits for
// readers only, never for writers.
func (m *mvccState) flushGrace() {
	for spins := 0; !m.graceBusy.CompareAndSwap(false, true); spins++ {
		graceBackoff(spins)
	}
	defer m.graceBusy.Store(false)
	if m.graceOn {
		m.waitDrained()
		m.endGrace()
	}
	m.flip()
	m.waitDrained()
	m.endGrace()
	m.nextGrace.Store(time.Now().UnixNano() + int64(graceGap))
}

// waitDrained waits for each old-parity counter in turn to read zero. A
// reader that counts itself there after its counter was read sees the
// epoch moved and uncounts (rFail): fScan needs no rescan.
func (m *mvccState) waitDrained() {
	par := (m.epoch.Load() - 1) & 1
	for i := range m.rs {
		for spins := 0; m.rs[i].rc[par].Load() != 0; spins++ {
			graceBackoff(spins)
		}
	}
}

func graceBackoff(spins int) {
	if spins < 50 {
		runtime.Gosched()
	} else {
		time.Sleep(20 * time.Microsecond)
	}
}

// graceEndedSince reports whether a grace period begun after epoch e has
// ended, running, without waiting, as much of one as it can: a dropped
// memtable whose drop read e may then be reused (reuse_safe).
func (m *mvccState) graceEndedSince(e uint64) bool {
	if m.doneE.Load() > e {
		return true
	}
	if !m.graceBusy.CompareAndSwap(false, true) {
		return false
	}
	defer m.graceBusy.Store(false)
	if m.graceOn {
		if !m.drained() {
			return m.doneE.Load() > e
		}
		m.endGrace()
		if m.doneE.Load() > e {
			return true
		}
	}
	m.flip()
	if m.drained() {
		m.endGrace()
	}
	return m.doneE.Load() > e
}

// graceEndsSoon is graceEndedSince, tried for a short while (a few
// milliseconds at most): long enough for the point reads under way to
// finish, never for a reader that stays, a View. For a caller that holds
// a lock someone in a View may need, and so must not wait for one.
func (m *mvccState) graceEndsSoon(e uint64) bool {
	for spins := 0; spins < graceSoonSpins; spins++ {
		if m.graceEndedSince(e) {
			return true
		}
		graceBackoff(spins)
	}
	return m.graceEndedSince(e)
}

const graceSoonSpins = 100

func (m *mvccState) reserve(w uint32, at HLC) {
	m.pend[w].v.Store(int64(at))
}

func (m *mvccState) clear(w uint32) {
	m.pend[w].v.Store(0)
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
func (db *FlexDB) commitWait(h HLC) {
	m := &db.mvcc
	if HLC(m.visible.Load()) >= h {
		return
	}
	for i := range m.pend {
		slot := &m.pend[i].v
		p := slot.Load()
		if p == 0 || HLC(p) >= h {
			continue
		}
		for spins := 0; slot.Load() == p; spins++ {
			if HLC(m.visible.Load()) >= h {
				return // another writer showed it
			}
			// The wait is for a write in flight, a few hundred
			// nanoseconds: spin first. runtime.Gosched takes the
			// scheduler's lock, which costs more than a short wait.
			switch {
			case spins < 2000:
			case spins < 2100:
				runtime.Gosched()
			default:
				time.Sleep(5 * time.Microsecond)
			}
		}
	}
	m.raise(int64(h))
}
