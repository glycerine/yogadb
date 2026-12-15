package yogadb

import (
	"sync"
	"sync/atomic"
)

// waker is how a goroutine waits for a condition that other goroutines
// make true: blocked until one of them wakes it. Nothing in yogadb polls:
// no time.Sleep, no runtime.Gosched, no loop that spins on a TryLock or
// an atomic (TestNoPollingInTheDatabase).
//
// The waits used to poll: runtime.Gosched a few times, then time.Sleep.
// A yield is a sleep by another name, and a spin burns a core to save a
// wake-up that sync.Mutex and the scheduler already save where it pays.
// And a sleep needs the clock to move. Under testing/synctest it moves only
// when every goroutine of the bubble is durably blocked, and one waiting
// for a sync.Mutex is not: if the sleeper, or its caller, holds that
// mutex, the sleep never ends, and neither does the test. (A caller that
// held a mutex of its own across Sync, with another goroutine waiting for
// it, hung so.) A waiter here blocks in sync.Cond.Wait, which is durable,
// and is woken by whoever makes its condition true, so it needs no clock
// at all, real or fake.
//
// The protocol (formal/tla/Wake.tla; each rule broken is a config there
// that loses a wakeup):
//
//	waiter:  enter                      count itself in waiters
//	         loop: g := gen             the generation now
//	               if its condition holds: break
//	               block(g)             until the generation is not g
//	         leave
//	changer: make the condition true    an atomic store
//	         wake                       if waiters > 0: next generation
//
// The changer reads waiters after its store, and the waiter reads its
// condition after it has counted itself and read the generation. The
// atomics are sequentially consistent, so one of the two sees the other:
// either the changer finds the waiter counted, and moves the generation
// on from the one the waiter read, or from a later one; or the waiter
// finds the condition true.
//
// The generation is why the condition is read with no lock held, as
// sync.Cond alone would not allow: a condition may be a piece of work
// (the grace period's is an attempt to end it, which itself wakes), and
// a changer never waits for a waiter that is reading one.
//
// A wake is for every waiter. A waiter woken reads its condition again,
// and waits again if it does not hold: a wake may be for another waiter's
// condition, or the condition may have turned false since.
//
// The zero value is ready to use.
type waker struct {
	// waiters counts the goroutines between enter and leave.
	waiters atomic.Int32
	// seq is the generation: wake moves it on, holding mu.
	seq atomic.Uint64
	mu  sync.Mutex
	c   sync.Cond // on mu; its L is set by the first to block
}

// enter counts the caller as a waiter. It comes before the waiter reads
// its condition for the last time before blocking.
func (w *waker) enter() { w.waiters.Add(1) }

func (w *waker) leave() { w.waiters.Add(-1) }

// gen returns the generation. A waiter reads it, then its condition, then
// blocks on it.
func (w *waker) gen() uint64 { return w.seq.Load() }

// block returns once the generation is no longer g: at once, if a wake
// came since the caller read it.
func (w *waker) block(g uint64) {
	w.mu.Lock()
	if w.c.L == nil {
		w.c.L = &w.mu
	}
	for w.seq.Load() == g {
		w.c.Wait()
	}
	w.mu.Unlock()
}

// wake wakes every waiter, if there is one. A changer calls it after the
// store that may have made a waiter's condition true, never before. With
// no waiter it is one atomic load.
func (w *waker) wake() {
	if w.waiters.Load() != 0 {
		w.wakeAll()
	}
}

func (w *waker) wakeAll() {
	w.mu.Lock()
	w.seq.Add(1)
	w.c.Broadcast()
	w.mu.Unlock()
}

// wait returns when cond holds. cond reads what a changer stores, and
// each such store is followed by wake.
func (w *waker) wait(cond func() bool) {
	if cond() {
		return
	}
	w.enter()
	for {
		g := w.gen()
		if cond() {
			break
		}
		w.block(g)
	}
	w.leave()
}
