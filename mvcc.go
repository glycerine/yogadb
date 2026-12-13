package yogadb

import (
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
type mvccState struct {
	visible atomic.Int64
	_       [56]byte
	pend    []paddedInt64 // one per write stripe; 0 = none
}

type paddedInt64 struct {
	v atomic.Int64
	_ [56]byte
}

func (m *mvccState) init(stripes int) {
	m.pend = make([]paddedInt64, stripes)
}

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
