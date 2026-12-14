package yogadb

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
)

// TestGetDoesNotTakeSubTableLock: a Get reads the memtable with no lock
// (MVCC.md, step 4), so it finishes while a writer holds the sub-table
// lock of its key, on the fast path and on the snapshot path alike.
func TestGetDoesNotTakeSubTableLock(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true, MemtableKind: MemtableKeyStable})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	_, err = db.Put("k", []byte("v1"), 0)
	panicOn(err)

	h := xxhash.Sum64String("k")
	ks := &db.mt.shards[memShardOf(h)].ks
	for _, fast := range []bool{true, false} {
		ks.mu.Lock()
		if !fast {
			// The stripe's readers have seen no watermark at or above
			// the key's version: the Get takes a snapshot.
			for i := range db.topMutRW.stripes {
				db.topMutRW.stripes[i].vis.Store(0)
			}
		}
		done := make(chan string, 1)
		go func() {
			v, ok, _, _, err := db.Get("k")
			panicOn(err)
			if !ok {
				done <- "<missing>"
				return
			}
			done <- string(v)
		}()
		select {
		case v := <-done:
			if v != "v1" {
				t.Fatalf("fast=%v: Get = %q", fast, v)
			}
		case <-time.After(2 * time.Second):
			ks.mu.Unlock()
			t.Fatalf("fast=%v: Get waited for the sub-table lock", fast)
		}
		ks.mu.Unlock()
	}
}

// TestLockFreeGetsRaceOverwrites: Gets racing writers that overwrite a few
// keys again and again, so that old versions are unlinked and their
// records reused, and new keys, so that the index and the arenas grow.
// Every value a Get returns is whole and its key's. Run it with -race
// too.
func TestLockFreeGetsRaceOverwrites(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true, MemtableKind: MemtableKeyStable})
	panicOn(err)
	defer db.Close()
	db.AllowReads()

	const hot = 8
	dur := 1500 * time.Millisecond
	if testing.Short() {
		dur = 300 * time.Millisecond
	}
	var stop atomic.Bool
	var wg sync.WaitGroup
	var fail atomic.Value
	for w := 0; w < 2; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for n := 1; !stop.Load(); n++ {
				k := fmt.Sprintf("hot%d", (n+w)%hot)
				if _, err := db.Put(k, []byte(fmt.Sprintf("%s:%d:%s", k, n*2+w, strings.Repeat("x", n%40))), 0); err != nil {
					fail.Store(err.Error())
					return
				}
				if n%16 == 0 {
					nk := fmt.Sprintf("new%d-%d", w, n)
					if _, err := db.Put(nk, []byte(nk+":0:"), 0); err != nil {
						fail.Store(err.Error())
						return
					}
				}
			}
		}(w)
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; !stop.Load(); i++ {
				j := i % hot
				k := fmt.Sprintf("hot%d", j)
				v, ok, _, _, err := db.Get(k)
				if err != nil {
					fail.Store(err.Error())
					return
				}
				if !ok {
					continue
				}
				parts := strings.SplitN(string(v), ":", 3)
				if len(parts) != 3 || parts[0] != k {
					fail.Store(fmt.Sprintf("Get(%s) = %q", k, v))
					return
				}
				n, err := strconv.Atoi(parts[1])
				if err != nil || len(parts[2]) != (n/2)%40 || strings.Trim(parts[2], "x") != "" {
					fail.Store(fmt.Sprintf("Get(%s) = %q: torn", k, v))
					return
				}
			}
		}()
	}
	time.Sleep(dur)
	stop.Store(true)
	wg.Wait()
	if f := fail.Load(); f != nil {
		t.Fatal(f)
	}
}

// TestUnlinkedVersionWaitsForReaders: a version record unlinked while a
// registered reader may be on it is not reused until a grace period has
// ended after the unlink (reclaim in Chain.lean), however many versions
// are written meanwhile; once the reader goes, records are reused.
func TestUnlinkedVersionWaitsForReaders(t *testing.T) {
	var mv mvccState
	mv.init(1, make([]readStripe, 1))
	s := newTestKeyStable(4)
	s.mv = &mv
	h := memHash("a")
	put := func(n int, floor HLC) {
		s.setHV(&KV{Key: "a", Value: []byte(fmt.Sprintf("a%d", n)), Hlc: HLC(n)}, h, false, floor)
	}
	put(10, 0)
	put(20, 0)

	// A reader registers and gets to a10, behind the head.
	e := mv.register(0)
	hd := s.lookup("a", h)
	r := ksKVIn(*s.versP.Load(), ksVerIn(*s.versP.Load(), hd).prev.Load())
	if string(r.Value) != "a10" {
		t.Fatalf("reader is on %q", r.Value)
	}
	// Writers move the floor past it, unlinking it, and go on writing.
	for i := 0; i < 4*ksLimboKick; i++ {
		n := 30 + 10*i
		put(n, HLC(n-10))
		if got := string(r.Value); got != "a10" {
			t.Fatalf("after the write of %d, the reader's record holds %q", n, got)
		}
	}
	mv.unregister(0, e)
	before := s.nvers
	for i := 0; i < 4*ksLimboKick; i++ {
		n := 1e6 + 10*i
		put(n, HLC(n-10))
	}
	if s.nvers > before+ksLimboKick+2 {
		t.Fatalf("records grew from %d to %d with no reader: limbo not reclaimed", before, s.nvers)
	}
}

// TestLookupSeesIndexReplaced: a writer that replaces the index while a
// lookup probes the old one, and then writes the key again, writes the
// new head to the new index only; the lookup looks again and returns it.
func TestLookupSeesIndexReplaced(t *testing.T) {
	s := newTestKeyStable(4)
	h := memHash("a")
	s.setHV(&KV{Key: "a", Value: []byte("old"), Hlc: 1}, h, true, 0)
	once := false
	ksTestHookLookup = func() {
		if once {
			return
		}
		once = true
		old := s.ix.Load()
		for i := 0; s.ix.Load() == old; i++ {
			k := fmt.Sprintf("k%d", i)
			s.setHV(&KV{Key: k, Hlc: 1}, memHash(k), true, 0)
		}
		s.setHV(&KV{Key: "a", Value: []byte("new"), Hlc: 2}, h, true, 0)
	}
	defer func() { ksTestHookLookup = nil }()
	e := s.lookup("a", h)
	if !once {
		t.Fatal("hook did not run")
	}
	if got := string(s.vkv(e).Value); got != "new" {
		t.Fatalf("lookup returned %q, want new", got)
	}
}

// TestLookupSeesRecordsAdded: the records are in chunks, found through a
// directory that a writer replaces when it adds a chunk. A lookup took
// the directory once, before its probe, and a head stored after that may
// name a record in a chunk that directory has not: a new version of a
// key, the 65th record of its sub-table. The lookup then indexed past
// the end of the directory it held, and Get panicked
// (TestFrozen_ConcurrentWithBackgroundFlush, once in many runs).
func TestLookupSeesRecordsAdded(t *testing.T) {
	s := newTestKeyStable(4)
	h := memHash("a")
	s.setHV(&KV{Key: "a", Value: []byte("old"), Hlc: 1}, h, true, 0)
	once := false
	ksTestHookLookupProbe = func() {
		if once {
			return
		}
		once = true
		// New versions of the key, until one is in a new chunk. The
		// index stays as it is: one key.
		ix, chunks := s.ix.Load(), len(*s.versP.Load())
		for i := 0; len(*s.versP.Load()) == chunks; i++ {
			if i > 1<<12 {
				t.Fatal("no chunk was added")
			}
			s.setHV(&KV{Key: "a", Value: []byte("new"), Hlc: HLC(2 + i)}, h, true, 0)
		}
		if s.ix.Load() != ix {
			t.Fatal("the index was replaced: not the case under test")
		}
	}
	defer func() { ksTestHookLookupProbe = nil }()
	e := s.lookup("a", h)
	if !once {
		t.Fatal("hook did not run")
	}
	if got := string(s.vkv(e).Value); got != "new" {
		t.Fatalf("lookup returned %q, want new", got)
	}
}
