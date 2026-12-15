package yogadb

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestViewFindLazySmallDuringInstall: an ordered Find with LAZY_SMALL
// returns its key's own value while the flusher installs other keys.
//
// An ordered Find is a View's: it reads at a snapshot with no read stripe,
// the flusher running. For LAZY_SMALL, having found its key in FlexSpace,
// it looked the key up a second time to pin the cached interval
// (findBuildKVZeroCopy): in the writer's sparse index and the writer's
// working copy of the interval's rows, which a lock-free reader may not
// read. An install that put a key into that interval between the search
// and the read of the row left Find with a neighbour's row: its value
// and its HLC, returned under the right key and vtyp, which are filled in
// from the first lookup. (TestYogaDBAPI/run_0011_seed_c2d326e0055bdef6,
// "db.Find value len=7 want 4", 4 runs in 4800.)
func TestViewFindLazySmallDuringInstall(t *testing.T) {
	db, _ := openTestDB(t, &Config{DisableBackgroundFlush: true})
	const n = 400
	key := func(i int) string { return fmt.Sprintf("k%04d", 2*i) }
	val := func(i int) string { return fmt.Sprintf("value-of-%04d-%s", 2*i, strings.Repeat("x", i%7)) }
	for i := 0; i < n; i++ {
		_, err := db.sess().Put(key(i), []byte(val(i)), 0)
		panicOn(err)
	}
	panicOn(db.sess().Sync())

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var finds atomic.Int64
	var bad atomic.Pointer[string]
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(r int) {
			defer wg.Done()
			defer func() {
				if p := recover(); p != nil {
					s := fmt.Sprintf("Find panicked: %v", p)
					bad.CompareAndSwap(nil, &s)
				}
			}()
			for j := r; ; j += 7 {
				select {
				case <-stop:
					return
				default:
				}
				i := j % n
				kvc, exact, err := db.sess().Find(GTE|LAZY_SMALL, key(i))
				finds.Add(1)
				if err != nil || kvc == nil {
					s := fmt.Sprintf("Find(GTE|LAZY_SMALL, %q): kvc=%v err=%v", key(i), kvc, err)
					bad.CompareAndSwap(nil, &s)
					return
				}
				if !exact || kvc.Key != key(i) || string(kvc.Value) != val(i) {
					s := fmt.Sprintf("Find(GTE|LAZY_SMALL, %q) = key %q exact=%v value %q hlc=%v, want value %q: the row of another key",
						key(i), kvc.Key, exact, kvc.Value, kvc.Hlc, val(i))
					bad.CompareAndSwap(nil, &s)
					kvc.Close()
					return
				}
				kvc.Close()
			}
		}(r)
	}
	// New keys between the old ones; each Sync installs them into the
	// intervals the readers are reading.
	deadline := time.Now().Add(3 * time.Second)
	rounds := 0
	for ; time.Now().Before(deadline) && bad.Load() == nil; rounds++ {
		for i := rounds % 3; i < n; i += 3 {
			_, err := db.sess().Put(fmt.Sprintf("%s_%06d", key(i), rounds), []byte("w"), 0)
			panicOn(err)
		}
		panicOn(db.sess().Sync())
	}
	close(stop)
	wg.Wait()
	if s := bad.Load(); s != nil {
		t.Fatalf("after %d Finds and %d Syncs: %s", finds.Load(), rounds, *s)
	}
	t.Logf("%d Finds during %d Syncs", finds.Load(), rounds)
}
