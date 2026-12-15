package yogadb

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unsafe"
)

// A wait whose condition holds returns at once: it is never counted, and
// it allocates nothing (the commit of every write goes through one).
func TestWakerNoWaitWhenConditionHolds(t *testing.T) {
	var w waker
	var ok atomic.Bool
	ok.Store(true)
	w.wait(ok.Load)
	if n := w.waiters.Load(); n != 0 {
		t.Fatalf("waiters = %v after the wait, want 0", n)
	}
	if g := w.gen(); g != 0 {
		t.Fatalf("generation = %v after a wait that did not block, want 0", g)
	}
	x := 7
	if n := testing.AllocsPerRun(1000, func() {
		w.wait(func() bool { return ok.Load() && x == 7 })
	}); n != 0 {
		t.Fatalf("a wait that did not block allocated %v times", n)
	}
}

// A wake with no waiter does nothing: it takes no lock and moves no
// generation, which is what lets a changer on a hot path call it. With a
// waiter counted it moves the generation on, and a block on the old one
// returns at once.
func TestWakerWakeWithNoWaiterDoesNothing(t *testing.T) {
	var w waker
	g := w.gen()
	w.mu.Lock() // a wake that took the lock would wait here for good
	w.wake()
	w.mu.Unlock()
	if w.gen() != g {
		t.Fatalf("a wake with waiters == 0 moved the generation")
	}
	w.enter()
	w.wake()
	if w.gen() == g {
		t.Fatalf("a wake with a waiter counted did not move the generation")
	}
	w.block(g) // returns: the generation is no longer g
	w.leave()
}

// One wake wakes every waiter (formal/tla/Wake_Bug_token.cfg: a token
// that one waiter consumes leaves the others asleep).
func TestWakerWakesEveryWaiter(t *testing.T) {
	var w waker
	var ok atomic.Bool
	const n = 16
	var done sync.WaitGroup
	for i := 0; i < n; i++ {
		done.Add(1)
		go func() {
			defer done.Done()
			w.wait(ok.Load)
		}()
	}
	waitFor(t, "every waiter to be counted", func() bool { return w.waiters.Load() == n })
	ok.Store(true)
	w.wake()
	finished := make(chan struct{})
	go func() { done.Wait(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		t.Fatalf("one wake did not wake all %v waiters: %v still wait", n, w.waiters.Load())
	}
	if got := w.waiters.Load(); got != 0 {
		t.Fatalf("waiters = %v after every wait returned, want 0", got)
	}
}

// A waiter woken while its condition does not hold waits again, and is
// woken again by the wake that follows the store.
func TestWakerRechecksItsCondition(t *testing.T) {
	var w waker
	var ok atomic.Bool
	var checks atomic.Int64
	returned := make(chan struct{})
	go func() {
		w.wait(func() bool { checks.Add(1); return ok.Load() })
		close(returned)
	}()
	waitFor(t, "the waiter to be counted", func() bool { return w.waiters.Load() == 1 })
	for i := 0; i < 5; i++ {
		before := checks.Load()
		w.wake() // for nothing: the condition is false
		waitFor(t, "the waiter to check again", func() bool { return checks.Load() > before })
		select {
		case <-returned:
			t.Fatalf("the wait returned with its condition false (wake %v)", i)
		default:
		}
	}
	ok.Store(true)
	w.wake()
	select {
	case <-returned:
	case <-time.After(10 * time.Second):
		t.Fatalf("the wait did not return after the store and its wake")
	}
}

// No wakeup is lost, whichever way a store and its wake interleave with
// a waiter's enter, gen and check (formal/tla/Wake.tla, Returns). Each
// round is one wait raced against one store-then-wake; a lost wakeup
// leaves the round's waiter asleep for good.
func TestWakerLosesNoWakeup(t *testing.T) {
	rounds := 200000
	if testing.Short() {
		rounds = 20000
	}
	var w waker
	var cond atomic.Int64 // the round whose condition holds
	start := make(chan int64)
	finished := make(chan int64)
	go func() {
		for r := range start {
			w.wait(func() bool { return cond.Load() >= r })
			finished <- r
		}
	}()
	defer close(start)
	for r := int64(1); r <= int64(rounds); r++ {
		start <- r
		// Vary where in the wait the store lands.
		for i := int64(0); i < r%7; i++ {
			runtime.Gosched()
		}
		cond.Store(r)
		w.wake()
		select {
		case <-finished:
		case <-time.After(20 * time.Second):
			t.Fatalf("round %v: the waiter was not woken: waiters=%v", r, w.waiters.Load())
		}
	}
}

// Many waiters, each on its own condition, and many changers: every
// waiter returns, and only once its own condition holds.
func TestWakerManyConditions(t *testing.T) {
	const n = 32
	var w waker
	var conds [n]atomic.Bool
	var early atomic.Int64
	var done sync.WaitGroup
	for i := 0; i < n; i++ {
		done.Add(1)
		go func(i int) {
			defer done.Done()
			w.wait(conds[i].Load)
			if !conds[i].Load() {
				early.Add(1)
			}
		}(i)
	}
	for i := 0; i < n; i++ {
		go func(i int) {
			for j := 0; j < i; j++ {
				runtime.Gosched()
			}
			conds[i].Store(true)
			w.wake()
		}(i)
	}
	finished := make(chan struct{})
	go func() { done.Wait(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(20 * time.Second):
		t.Fatalf("%v waiters never returned", w.waiters.Load())
	}
	if e := early.Load(); e != 0 {
		t.Fatalf("%v waits returned before their condition held", e)
	}
}

// The reason for the waker: a wait needs no clock. In a synctest bubble
// the clock moves only when every goroutine is durably blocked. Here the
// waiter holds a mutex while it waits, and another goroutine waits for
// that mutex, which is not a durable block: the clock cannot move. A
// wait that slept (as yogadb's did) would never wake, and this test would
// hang; the waker's is ended by the wake, with the clock where it was.
func TestWakerNeedsNoClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var w waker
		var ok atomic.Bool
		var mu sync.Mutex
		t0 := time.Now()

		held := make(chan struct{})
		waited := make(chan struct{})
		go func() { // waits, holding mu, as a caller's lock is held across Sync
			mu.Lock()
			close(held)
			w.wait(ok.Load)
			mu.Unlock()
			close(waited)
		}()
		<-held
		var wants atomic.Bool
		got := make(chan struct{})
		go func() { // not durably blocked while it waits for mu
			wants.Store(true)
			mu.Lock()
			mu.Unlock()
			close(got)
		}()
		// Both are where they wait: the first counted in waiters, the
		// second about to block on mu. Yield long enough for them to
		// have blocked: with the old wait, 50 yields and then a sleep
		// (graceBackoff), this is where the sleep begins that never
		// ends, as long as the store below comes after it.
		for w.waiters.Load() == 0 || !wants.Load() {
			runtime.Gosched()
		}
		for i := 0; i < 100000; i++ {
			runtime.Gosched()
		}
		ok.Store(true)
		w.wake()
		<-waited
		<-got
		if d := time.Since(t0); d != 0 {
			t.Fatalf("the bubble's clock moved by %v: the wait needed it", d)
		}
	})
}

// Nothing in yogadb polls: a goroutine that waits for another blocks
// until that one wakes it (waker), or on a mutex. It does not sleep, which
// needs the clock, and hangs a synctest bubble whenever some goroutine of
// it waits for a mutex; it does not yield in a loop, which is a sleep by
// another name; and it does not spin. This reads the package's source
// and fails on a call to time.Sleep or runtime.Gosched outside the tests,
// and on a loop with an empty body.
func TestNoPollingInTheDatabase(t *testing.T) {
	files, err := filepath.Glob("*.go")
	panicOn(err)
	fset := token.NewFileSet()
	checked := 0
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		panicOn(err)
		f, err := parser.ParseFile(fset, name, src, parser.ParseComments)
		panicOn(err)
		// A test helper kept in a non-test file says so in its build
		// constraint; everything else is the database.
		if isTestOnlyFile(f) {
			continue
		}
		checked++
		pkg := map[string]string{} // what this file calls time and runtime
		for _, imp := range f.Imports {
			for _, p := range []string{"time", "runtime"} {
				if imp.Path.Value == `"`+p+`"` {
					pkg[p] = p
					if imp.Name != nil {
						pkg[p] = imp.Name.Name
					}
				}
			}
		}
		calls := func(n ast.Node, p, fn string) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return false
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || sel.Sel.Name != fn {
				return false
			}
			x, ok := sel.X.(*ast.Ident)
			return ok && pkg[p] != "" && x.Name == pkg[p]
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch {
			case calls(n, "time", "Sleep"):
				t.Errorf("%v: time.Sleep: wait with a waker (wake.go), not the clock", fset.Position(n.Pos()))
			case calls(n, "runtime", "Gosched"):
				t.Errorf("%v: runtime.Gosched: wait with a waker (wake.go), not by yielding", fset.Position(n.Pos()))
			}
			// A loop with an empty body: a spin.
			if loop, ok := n.(*ast.ForStmt); ok && len(loop.Body.List) == 0 {
				t.Errorf("%v: a loop with an empty body: a spin", fset.Position(n.Pos()))
			}
			return true
		})
	}
	if checked < 20 {
		t.Fatalf("read only %v source files: is the test run in the package's directory?", checked)
	}
}

// isTestOnlyFile reports a file built only for tests (a build tag naming
// a test-only configuration).
func isTestOnlyFile(f *ast.File) bool {
	for _, g := range f.Comments {
		if g.Pos() > f.Package {
			break
		}
		for _, c := range g.List {
			if strings.HasPrefix(c.Text, "//go:build") && strings.Contains(c.Text, "ignore") {
				return true
			}
		}
	}
	return false
}

// waitFor polls f, yielding, for a state another goroutine is about to
// reach. (A test may poll: it is the database that must not.)
func waitFor(t *testing.T, what string, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !f() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %v", what)
		}
		runtime.Gosched()
	}
}

// The counts that every reader or writer reads on its way out sit where
// only a waiter writes them: the grace waker at the start of a cache
// line of its own, and a reservation slot a whole number of lines.
func TestWakerLayout(t *testing.T) {
	var m mvccState
	if off := unsafe.Offsetof(m.gw); off%64 != 0 {
		t.Errorf("mvccState.gw is at offset %v, not at the start of a cache line", off)
	}
	if off := unsafe.Offsetof(m.missed); off%64 != 0 || off-unsafe.Offsetof(m.gw) < 64 {
		t.Errorf("mvccState.missed is at offset %v: it shares a line with gw", off)
	}
	if sz := unsafe.Sizeof(pendSlot{}); sz%64 != 0 {
		t.Errorf("a reservation slot is %v bytes, not a whole number of cache lines", sz)
	}
	var s pendSlot
	if off := unsafe.Offsetof(s.w) + unsafe.Offsetof(s.w.waiters); off >= 64 {
		t.Errorf("a slot's waiter count is at offset %v, not on the line of its reservation", off)
	}
}
