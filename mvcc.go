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
	// publishing is set by the one writer computing the watermark; the
	// others waiting watch visible rather than all scan the reservations
	// at once. It is read before it is swapped, so the waiters share its
	// cache line until it changes.
	publishing atomic.Bool
	_          [63]byte
	pend       []paddedInt64 // one per write stripe; 0 = none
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

// commitWait returns once visible covers h. It waits for writers only: those
// that took an HLC below h and are still applying it, each for the few
// microseconds it holds its stripe.
func (db *FlexDB) commitWait(h HLC) {
	for spins := 0; db.visibleHLC() < h; spins++ {
		if p := &db.mvcc.publishing; !p.Load() && p.CompareAndSwap(false, true) {
			db.publishVisible()
			p.Store(false)
			if db.visibleHLC() >= h {
				return
			}
		}
		// The wait is for a write in flight, a few hundred nanoseconds:
		// spin on visible first. runtime.Gosched here would take the
		// scheduler's lock on every turn, which costs more than the wait.
		switch {
		case spins < 200:
			for j := 0; j < 20 && db.visibleHLC() < h; j++ {
			}
		case spins < 300:
			runtime.Gosched()
		default:
			time.Sleep(5 * time.Microsecond)
		}
	}
}
