package yogadb

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// flushFairnessDB returns a db whose memtable holds n unflushed keys, and
// the keys.
func flushFairnessDB(t *testing.T, n int) (*FlexDB, []string) {
	fs, dir := newTestFS(t)
	db, err := OpenFlexDB(dir, &Config{FS: fs, DisableBackgroundFlush: true, OmitMemWalFsync: true})
	if err != nil {
		t.Fatalf("OpenFlexDB: %v", err)
	}
	db.AllowReads()
	keys := make([]string, n)
	val := make([]byte, 32)
	for i := range keys {
		// spread over the key space, so the flush writes every page
		keys[i] = fmt.Sprintf("k%016x", uint64(i)*0x9E3779B97F4A7C15)
		if _, err := db.sess().Put(keys[i], val, 0); err != nil {
			t.Fatalf("Put: %v", err)
		}
	}
	return db, keys
}

// A background flush of a large memtable takes seconds. It holds readers
// out only a chunk at a time, so that they do not have to wait for all of
// it; but that is no use if the flusher takes its next chunk before the
// readers it let go have run. Scans right after a load did 500 to 1,200
// Finds a second for as long as the flush ran, where they do a million.
// Readers must keep a fair share of the time while a flush runs.
func TestFlushFairness_ReadersRunDuringFlush(t *testing.T) {
	if raceEnabled {
		t.Skip("test is flaky under -race, so skipping")
	}
	const n = 200000
	ops := map[string]func(db *FlexDB, keys []string, i int, at *string){
		"ordered Find": func(db *FlexDB, keys []string, i int, at *string) {
			kvc, _, err := db.sess().Find(GT, *at)
			panicOn(err)
			if kvc == nil {
				*at = ""
				return
			}
			*at = kvc.Key
			kvc.Close()
		},
		"Get": func(db *FlexDB, keys []string, i int, at *string) {
			_, found, _, _, err := db.sess().Get(keys[(i*7919)%len(keys)])
			panicOn(err)
			if !found {
				panic("Get: key not found")
			}
		},
	}
	for name, op := range ops {
		t.Run(name, func(t *testing.T) {
			db, keys := flushFairnessDB(t, n)
			defer db.Close()

			// the reader's rate with no flush running
			at := ""
			op(db, keys, 0, &at) // the first ordered read puts the memtable in order
			const warm = 100 * time.Millisecond
			alone := 0
			for t0 := time.Now(); time.Since(t0) < warm; alone++ {
				op(db, keys, alone, &at)
			}
			aloneRate := float64(alone) / warm.Seconds()

			// and with one
			var stop atomic.Bool
			var during int64
			var wg sync.WaitGroup
			wg.Add(1)
			started := make(chan struct{})
			go func() {
				defer wg.Done()
				close(started)
				i := 0
				for ; !stop.Load(); i++ {
					op(db, keys, i, &at)
				}
				atomic.StoreInt64(&during, int64(i))
			}()
			<-started
			t0 := time.Now()
			panicOn(db.doFlush())
			took := time.Since(t0)
			stop.Store(true)
			wg.Wait()
			if db.frozen != nil {
				t.Fatalf("the flush did not finish")
			}
			duringRate := float64(atomic.LoadInt64(&during)) / took.Seconds()
			t.Logf("%s: %.0f/s alone, %.0f/s during a flush of %d keys that took %v", name, aloneRate, duringRate, n, took.Round(time.Millisecond))
			if duringRate < aloneRate/10 {
				t.Fatalf("%s: %.0f/s during a background flush, %.0f/s without one: readers got %.2f%% of their rate, want at least 10%%",
					name, duringRate, aloneRate, 100*duringRate/aloneRate)
			}
		})
	}
}

// Rule R1 of NEW_LOCKING.md: a sweep of the read stripes does not start
// while a reader that the last sweep held up is still waiting. Without it
// the second sweep below is taken before the reader has woken.
func TestFlushFairness_SweepWaitsForHeldUpReader(t *testing.T) {
	var l dbLocks
	l.init()
	for round := 0; round < 200; round++ {
		l.sweepR()
		var got atomic.Bool
		done := make(chan struct{})
		go func() {
			i := l.lockRead() // finds the sweep announced
			got.Store(true)
			l.unlockRead(i)
			close(done)
		}()
		for l.gateWaiters.Load() == 0 {
			time.Sleep(10 * time.Microsecond)
		}
		l.unsweepR()
		l.sweepR() // back to back
		if !got.Load() {
			t.Fatalf("round %d: a second sweep started before the reader that the first one held up had its stripe", round)
		}
		l.unsweepR()
		<-done
		if n := l.gateWaiters.Load(); n != 0 {
			t.Fatalf("round %d: gateWaiters = %d with nobody waiting", round, n)
		}
	}
}

// With nobody reading, a background flush leaves no turns: it costs what
// it did.
func TestFlushFairness_NoPauseWhenIdle(t *testing.T) {
	db, _ := flushFairnessDB(t, 100000)
	defer db.Close()
	panicOn(db.doFlush())
	if db.frozen != nil {
		t.Fatalf("the flush did not finish")
	}
	if n := db.flushPauses.Load(); n != 0 {
		t.Fatalf("a flush with no readers left them %d turns, want 0", n)
	}
}

// A View issued while a background flush runs gets in between two chunks
// of it: it does not wait for the whole flush, which after a large load
// is seconds. It reads the partly flushed memtable, and sees every key.
func TestFlushFairness_ViewRunsBetweenChunks(t *testing.T) {
	const n = 200000
	db, keys := flushFairnessDB(t, n)
	defer db.Close()
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { // a reader, so that the flusher leaves turns we can count
		defer wg.Done()
		for i := 0; !stop.Load(); i++ {
			// A Get that finds its key in a memtable or a cached
			// interval holds no stripe (getFast); one that reads
			// FlexSpace does, as this one does.
			L := &db.topMutRW
			s := L.lockRead()
			_, _, _, _, err := db.getPassthrough(keys[(i*7919)%n], false)
			L.unlockRead(s)
			panicOn(err)
		}
	}()
	defer func() {
		stop.Store(true)
		wg.Wait()
	}()
	flushed := make(chan error, 1)
	go func() { flushed <- db.doFlush() }()
	for db.flushPauses.Load() < 3 {
		select {
		case err := <-flushed:
			t.Fatalf("the flush finished after %d chunks, before the View was issued: %v", db.flushPauses.Load(), err)
		default:
			time.Sleep(50 * time.Microsecond)
		}
	}
	type seen struct {
		keys     int
		midFlush bool
	}
	viewed := make(chan seen, 1)
	go func() {
		var s seen
		panicOn(db.sess().View(func(ro *ReadOnlyTx) error {
			s.midFlush = db.frozen != nil
			ro.Ascend("", func(key string, value []byte, vtyp uint64, hlc HLC) bool {
				s.keys++
				return true
			})
			return nil
		}))
		viewed <- s
	}()
	var s seen
	select {
	case err := <-flushed:
		panicOn(err)
		s = <-viewed
		t.Fatalf("the View waited for the whole flush (it ran with the frozen memtable present: %v)", s.midFlush)
	case s = <-viewed:
	}
	if !s.midFlush {
		t.Fatalf("the View returned before the flush ended but did not find it in progress")
	}
	if s.keys != n {
		t.Fatalf("the View, between two chunks of the flush, saw %d keys, want %d", s.keys, n)
	}
	panicOn(<-flushed)
	if db.frozen != nil {
		t.Fatalf("the flush did not finish after the View")
	}
	stop.Store(true)
	wg.Wait()
	for i := 0; i < n; i += 997 {
		if _, found, _, _, err := db.sess().Get(keys[i]); err != nil || !found {
			t.Fatalf("after the flush, Get(%q) = found %v, err %v", keys[i], found, err)
		}
	}
}
