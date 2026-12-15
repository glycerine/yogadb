package yogadb

import (
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/cespare/xxhash/v2"
	"github.com/glycerine/vfs"
)

// Reader snapshots and the version floor (MVCC.md, sections 3.2 and 3.4).

// TestGetReadsAtItsSnapshot: a Get that has taken its snapshot returns the
// version at that snapshot, though the key is overwritten again and again
// from then on. The Get takes its snapshot inside the sub-table lock of
// its lookup and walks the chain under the same hold (keyStable.getVisH),
// so the overwrites wait for it; were they to come between, the floor,
// kept below every registered reader's snapshot, would keep the version
// (the scenario of MVCC.md, section 3.2).
func TestGetReadsAtItsSnapshot(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()

	_, err = db.sess().Put("k", []byte("v0"), 0)
	panicOn(err)

	taken := make(chan struct{})
	release := make(chan struct{})
	db.testHookGetSnap = func() {
		db.testHookGetSnap = nil // only the first Get waits
		close(taken)
		<-release
	}
	type res struct {
		val   []byte
		found bool
	}
	got := make(chan res)
	go func() {
		val, found, _, _, err := db.sess().Get("k")
		panicOn(err)
		got <- res{val, found}
	}()
	<-taken
	wrote := make(chan struct{})
	go func() {
		for i := 1; i <= 5; i++ {
			_, err := db.sess().Put("k", []byte(fmt.Sprintf("v%d", i)), 0)
			panicOn(err)
		}
		close(wrote)
	}()
	time.Sleep(20 * time.Millisecond) // the overwrites start, and wait
	close(release)
	<-wrote
	r := <-got
	if !r.found || string(r.val) != "v0" {
		t.Fatalf("Get with its snapshot before the overwrites: got %q found=%v, want \"v0\"", r.val, r.found)
	}
	// A Get that starts now sees the last overwrite.
	val, found, _, _, err := db.sess().Get("k")
	panicOn(err)
	if !found || string(val) != "v5" {
		t.Fatalf("new Get: got %q found=%v, want \"v5\"", val, found)
	}
}

// TestGetAfterRecoveryAtSnapshot: the versions replayed from the MEMWAL
// at open are at or below the watermark, so a Get's snapshot includes
// them.
func TestGetAfterRecoveryAtSnapshot(t *testing.T) {
	dir := "test_get_after_recovery"
	fs := vfs.NewCrashableMem()
	panicOn(fs.MkdirAll(dir, 0755))
	cfg := func(f vfs.FS) *Config { return &Config{FS: f, DisableBackgroundFlush: true} }
	db, err := OpenFlexDB(dir, cfg(fs))
	panicOn(err)
	db.AllowReads()
	for i := 0; i < 100; i++ {
		_, err = db.sess().Put(fmt.Sprintf("k%03d", i), []byte(fmt.Sprintf("v%d", i)), 0)
		panicOn(err)
	}
	panicOn(db.sess().Sync())

	crashed := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 0, RNG: rand.New(rand.NewPCG(1, 2))})
	db2, err := OpenFlexDB(dir, cfg(crashed))
	panicOn(err)
	defer db2.Close()
	db2.AllowReads()
	for i := 0; i < 100; i++ {
		val, found, _, _, err := db2.sess().Get(fmt.Sprintf("k%03d", i))
		panicOn(err)
		if !found || string(val) != fmt.Sprintf("v%d", i) {
			t.Fatalf("k%03d after recovery: got %q found=%v (visible %v)", i, val, found, db2.visibleHLC())
		}
	}
}

// chainLen is the number of versions key's chain holds in the active
// memtable, the newest included.
func chainLen(db *FlexDB, key string) int {
	h := xxhash.Sum64String(key)
	ks := &db.mt.shards[memShardOf(h)].ks
	ks.mu.Lock()
	defer ks.mu.Unlock()
	slot, found := ks.findSlotByString(key, h)
	if !found {
		return 0
	}
	n := 0
	for p := ks.headOf(slot); p > 0; p = ks.ver(p).prev.Load() {
		n++
	}
	return n
}

// TestFloorFollowsWritesWithoutReaders: with no reader holding a
// snapshot, the floor follows the writers a grace gap or so behind, so a
// key overwritten again and again keeps only the versions of the last
// gaps, and writes spaced wider than that keep a version or two.
func TestFloorFollowsWritesWithoutReaders(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	const n = 2000
	for i := 0; i < n; i++ {
		_, err = db.sess().Put("k", []byte(fmt.Sprintf("v%d", i)), 0)
		panicOn(err)
	}
	if f, v := db.mvcc.floor.Load(), db.mvcc.visible.Load(); f == 0 || f > v {
		t.Fatalf("floor %d, visible %d: want 0 < floor <= visible", f, v)
	}
	if c := chainLen(db, "k"); c > n/2 {
		t.Fatalf("%d versions kept of a key overwritten %d times with no reader", c, n)
	}
	for i := 0; i < 6; i++ {
		time.Sleep(3 * graceGap)
		_, err = db.sess().Put("k", []byte(fmt.Sprintf("w%d", i)), 0)
		panicOn(err)
	}
	if c := chainLen(db, "k"); c > 3 {
		t.Fatalf("%d versions kept of a key written every %v with no reader", c, 3*graceGap)
	}
}

// TestGetsRacingOverwritesNeverGoBack: readers Get keys that writers keep
// overwriting with rising counters, while the floor moves and versions
// are dropped. A reader's snapshots only rise, so the counter it reads
// for a key never goes back, and a key written before it began is always
// found.
func TestGetsRacingOverwritesNeverGoBack(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()

	const keys, writers, readers, rounds = 16, 4, 4, 3000
	key := func(i int) string { return fmt.Sprintf("k%02d", i) }
	for i := 0; i < keys; i++ {
		_, err = db.sess().Put(key(i), []byte(fmt.Sprintf("%08d", 0)), 0)
		panicOn(err)
	}
	var wg, rg sync.WaitGroup
	stop := make(chan struct{})
	var bad atomic.Int64
	var msg atomic.Value
	for r := 0; r < readers; r++ {
		rg.Add(1)
		go func(r int) {
			defer rg.Done()
			last := make([]int, keys)
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				i := (n*7 + r) % keys
				val, found, _, _, err := db.sess().Get(key(i))
				panicOn(err)
				var c int
				if found {
					fmt.Sscanf(string(val), "%d", &c)
				}
				if !found || c < last[i] {
					bad.Add(1)
					msg.Store(fmt.Sprintf("reader %d key %d: found=%v counter %d after %d", r, i, found, c, last[i]))
					return
				}
				last[i] = c
			}
		}(r)
	}
	// Each writer owns the keys i with i%writers == w, so a key's
	// counter rises with its HLC.
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for c := 1; c <= rounds; c++ {
				for i := w; i < keys; i += writers {
					_, err := db.sess().Put(key(i), []byte(fmt.Sprintf("%08d", c)), 0)
					panicOn(err)
				}
			}
		}(w)
	}
	wg.Wait()
	close(stop)
	rg.Wait()
	if bad.Load() != 0 {
		t.Fatal(msg.Load())
	}
	if db.mvcc.floor.Load() == 0 {
		t.Fatalf("the floor never moved")
	}
}

// TestFloorFollowsBatches: Batch commits, which stop the writers rather
// than end through endWrite, move the floor too.
func TestFloorFollowsBatches(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	for i := 0; i < 8; i++ {
		b := db.sess().NewBatch()
		panicOn(b.Set("a", []byte(fmt.Sprintf("v%d", i)), 0))
		panicOn(b.Set("b", []byte(fmt.Sprintf("v%d", i)), 0))
		_, err := b.Commit(false)
		panicOn(err)
		time.Sleep(3 * graceGap)
	}
	if a, b := chainLen(db, "a"), chainLen(db, "b"); a > 3 || b > 3 {
		t.Fatalf("versions kept of two keys batch-written every %v with no reader: %d and %d", 3*graceGap, a, b)
	}
}

// TestReadStripeOneCacheLine: a read stripe's mutex, reader counters and
// cached watermark share one cache line and no other stripe's, so a Get
// that takes a stripe registers on the line it already holds.
func TestReadStripeOneCacheLine(t *testing.T) {
	if s := unsafe.Sizeof(readStripe{}); s != 64 {
		t.Fatalf("sizeof(readStripe) = %d, want 64", s)
	}
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	if p := uintptr(unsafe.Pointer(&db.topMutRW.stripes[0])); p%64 != 0 {
		t.Fatalf("read stripes at %#x, not on a 64-byte boundary", p)
	}
}

// TestGetSkipsAppliedUnpublished: a Put applied to the memtable but not
// yet below the watermark is invisible to a Get, which returns the
// version before it; once the Put returns, a Get sees it.
func TestGetSkipsAppliedUnpublished(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	_, err = db.sess().Put("k", []byte("v0"), 0)
	panicOn(err)

	applied, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	db.testHookApplied = func(HLC) {
		once.Do(func() {
			close(applied)
			<-release
		})
	}
	done := make(chan struct{})
	go func() {
		_, err := db.sess().Put("k", []byte("v1"), 0)
		panicOn(err)
		close(done)
	}()
	<-applied
	val, found, _, _, err := db.sess().Get("k")
	panicOn(err)
	close(release)
	<-done
	db.testHookApplied = nil
	if !found || string(val) != "v0" {
		t.Fatalf("a Get during an unpublished Put read %q found=%v, want \"v0\"", val, found)
	}
	val, found, _, _, err = db.sess().Get("k")
	panicOn(err)
	if !found || string(val) != "v1" {
		t.Fatalf("a Get after the Put returned read %q found=%v, want \"v1\"", val, found)
	}
}
