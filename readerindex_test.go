package yogadb

import (
	"fmt"
	"math/rand"
	"testing"
	"time"
)

// checkReaderIndex: the published reader index is of db.tree and holds
// exactly its anchors, and floor finds the anchor the tree finds.
func checkReaderIndex(t *testing.T, db *FlexDB, probes []string) {
	t.Helper()
	ri := db.ridxPub.Load()
	if ri == nil || ri.t != db.tree {
		t.Fatalf("reader index not published for the current tree")
	}
	var want []*dbAnchor
	for n := db.tree.leafHead; n != nil; n = n.next {
		for i := 0; i < n.count; i++ {
			want = append(want, n.anchors[i])
		}
	}
	if ri.ix.Len() != len(want) {
		t.Fatalf("reader index has %d anchors, tree %d", ri.ix.Len(), len(want))
	}
	i := 0
	ri.ix.Scan(func(it ridxItem) bool {
		if it.a != want[i] || it.key != want[i].key {
			t.Fatalf("reader index anchor %d is %q, tree's %q", i, it.key, want[i].key)
		}
		i++
		return true
	})
	for _, k := range probes {
		var nh memSparseIndexTreeHandler
		db.tree.findAnchorPos(k, &nh)
		if a := ri.floor(k); a != nh.node.anchors[nh.idx] {
			t.Fatalf("floor(%q) = %q, tree finds %q", k, a.key, nh.node.anchors[nh.idx].key)
		}
	}
}

// TestReaderIndexFollowsTree: through flushes that split intervals and
// append new ones, and across a reopen (a tree rebuilt from disk), the
// reader index published when a sweep ends holds the tree's anchors.
func TestReaderIndexFollowsTree(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenFlexDB(dir, &Config{OmitMemWalFsync: true})
	panicOn(err)
	db.AllowReads()
	rng := rand.New(rand.NewSource(5))
	var probes []string
	for i := 0; i < 500; i++ {
		probes = append(probes, fmt.Sprintf("k%06d", rng.Intn(60000)))
	}
	probes = append(probes, "", "a", "zzz")
	for round := 0; round < 10; round++ {
		for i := 0; i < 4000; i++ {
			k := fmt.Sprintf("k%06d", rng.Intn(20000)+round*4000)
			_, err := db.sess().Put(k, []byte("v"), 0)
			panicOn(err)
		}
		panicOn(db.sess().Sync())
		checkReaderIndex(t, db, probes)
	}
	if n := db.ridxPub.Load().ix.Len(); n < 100 {
		t.Fatalf("only %d anchors; the test needs many splits", n)
	}
	db.Close()
	db, err = OpenFlexDB(dir, &Config{OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	_, err = db.sess().Put("k000001", []byte("w"), 0)
	panicOn(err)
	panicOn(db.sess().Sync())
	checkReaderIndex(t, db, probes)
}

// TestLowerHitAcrossSplit: a lock-free reader that found its anchor in
// the reader index before a flush split the anchor's interval reads the
// split's left view either while the flush is still going (stage 0: the
// view must still hold the rows that moved right, holdView) or after the
// new index and views are published (stage 1: it must notice the new
// index and read again). Either way it finds its key.
func TestLowerHitAcrossSplit(t *testing.T) {
	for stage := 0; stage < 2; stage++ {
		t.Run(fmt.Sprintf("stage%d", stage), func(t *testing.T) {
			db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true})
			panicOn(err)
			defer db.Close()
			db.AllowReads()
			pad := string(make([]byte, 200))
			for i := 0; i < 200; i++ {
				_, err := db.sess().Put(fmt.Sprintf("k%04d0", i), []byte(fmt.Sprintf("v%d%s", i, pad)), 0)
				panicOn(err)
			}
			panicOn(db.sess().Sync())
			const key = "k01990"
			if _, ok, handled := db.lowerHit(key); !ok || !handled {
				t.Fatalf("lowerHit(%s) before the split: ok %v handled %v", key, ok, handled)
			}
			before := db.ridxPub.Load().ix.Len()

			found, ready, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var got KV
			var ok, handled bool
			first := true
			db.testHookLowerHit = func() {
				if first {
					first = false
					close(found)
					<-ready
				}
			}
			db.testHookPublishLower = func(s int) {
				if s == stage {
					db.testHookPublishLower = nil
					close(ready)
					<-done
				}
			}
			go func() {
				got, ok, handled = db.lowerHit(key)
				close(done)
			}()
			<-found
			// Split the interval: new keys among its rows.
			for i := 0; i < 200; i++ {
				_, err := db.sess().Put(fmt.Sprintf("k%04d5", i), []byte("w"+pad), 0)
				panicOn(err)
			}
			panicOn(db.sess().Sync())
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatalf("no reader index published with a split")
			}
			if after := db.ridxPub.Load().ix.Len(); after <= before {
				t.Fatalf("no split: %d anchors before, %d after", before, after)
			}
			if !handled || !ok || got.Key != key {
				t.Fatalf("lowerHit(%s) across the split: %q ok %v handled %v", key, got.Key, ok, handled)
			}
		})
	}
}

// TestLowerHitRacesFlushes: readers calling lowerHit with no lock while a
// writer's flushes split and append intervals. The keys they read were
// written once, before, so lowerHit either declines (not cached) or finds
// the key's one version.
func TestLowerHitRacesFlushes(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	const n = 3000
	for i := 0; i < n; i++ {
		_, err := db.sess().Put(fmt.Sprintf("k%05d0", i), []byte(fmt.Sprintf("v%d", i)), 0)
		panicOn(err)
	}
	panicOn(db.sess().Sync())
	stop := make(chan struct{})
	errs := make(chan error, 4)
	hits := make([]int, 4)
	for r := 0; r < 4; r++ {
		go func(r int) {
			rng := rand.New(rand.NewSource(int64(r)))
			for {
				select {
				case <-stop:
					errs <- nil
					return
				default:
				}
				i := rng.Intn(n)
				key := fmt.Sprintf("k%05d0", i)
				kv, ok, handled := db.lowerHit(key)
				if !handled {
					continue
				}
				hits[r]++
				if !ok || kv.Key != key || string(kv.Value) != fmt.Sprintf("v%d", i) {
					errs <- fmt.Errorf("lowerHit(%s) = %q %q ok %v", key, kv.Key, kv.Value, ok)
					return
				}
			}
		}(r)
	}
	rng := rand.New(rand.NewSource(9))
	for round := 0; round < 30; round++ {
		for i := 0; i < 1000; i++ {
			_, err := db.sess().Put(fmt.Sprintf("k%05d%d", rng.Intn(n+500), 1+rng.Intn(9)), []byte("w"), 0)
			panicOn(err)
		}
		panicOn(db.sess().Sync())
	}
	close(stop)
	for r := 0; r < 4; r++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if hits[0] == 0 {
		t.Fatalf("no hits")
	}
}

// TestLockFreeScanAcrossSplit: a lock-free cursor that found an anchor in
// one reader index, and then reads its interval after a split has
// published a new index and the left interval's shorter view, must not
// go on in the old index, which has not the right interval's anchor.
func TestLockFreeScanAcrossSplit(t *testing.T) {
	for stage := 0; stage < 2; stage++ {
		t.Run(fmt.Sprintf("stage%d", stage), func(t *testing.T) {
			db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true})
			panicOn(err)
			defer db.Close()
			db.AllowReads()
			pad := string(make([]byte, 200))
			for i := 0; i < 200; i++ {
				_, err := db.sess().Put(fmt.Sprintf("k%04d0", i), []byte(fmt.Sprintf("v%d%s", i, pad)), 0)
				panicOn(err)
			}
			panicOn(db.sess().Sync())
			before := db.ridxPub.Load().ix.Len()

			found, ready, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
			first := true
			db.testHookLfRows = func() {
				if first {
					first = false
					close(found)
					<-ready
				}
			}
			db.testHookPublishLower = func(s int) {
				if s == stage {
					db.testHookPublishLower = nil
					close(ready)
					<-done
				}
			}
			var keys []string
			go func() {
				defer close(done)
				fc := flexCursor{lf: true}
				panicOn(db.lfSeekGE(&fc, "k01900", false))
				for fc.positioned {
					for _, kv := range fc.rows[fc.kvIdx:] {
						keys = append(keys, kv.Key)
					}
					panicOn(db.lfNextInterval(&fc))
				}
			}()
			<-found
			// Split the interval: new keys among its rows.
			for i := 0; i < 200; i++ {
				_, err := db.sess().Put(fmt.Sprintf("k%04d5", i), []byte("w"+pad), 0)
				panicOn(err)
			}
			panicOn(db.sess().Sync())
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatalf("no reader index published with a split")
			}
			if after := db.ridxPub.Load().ix.Len(); after <= before {
				t.Fatalf("no split: %d anchors before, %d after", before, after)
			}
			have := map[string]bool{}
			for i, k := range keys {
				if i > 0 && k <= keys[i-1] {
					t.Fatalf("row %d: %q after %q", i, k, keys[i-1])
				}
				have[k] = true
			}
			for i := 190; i < 200; i++ {
				if k := fmt.Sprintf("k%04d0", i); !have[k] {
					t.Fatalf("the scan across the split lost %q (%d rows)", k, len(keys))
				}
			}
		})
	}
}

// TestLockFreeStepAcrossSplit: a lock-free cursor stepping from one
// interval to the next (lfStep), when the next splits and the new index
// and the next's shorter view are published while it reads that view,
// must not step on in the old index, which has not the right interval's
// anchor.
func TestLockFreeStepAcrossSplit(t *testing.T) {
	db, err := OpenFlexDB(t.TempDir(), &Config{OmitMemWalFsync: true})
	panicOn(err)
	defer db.Close()
	db.AllowReads()
	pad := string(make([]byte, 200))
	for i := 0; i < 200; i++ {
		_, err := db.sess().Put(fmt.Sprintf("k%04d0", i), []byte(fmt.Sprintf("v%d%s", i, pad)), 0)
		panicOn(err)
	}
	panicOn(db.sess().Sync())
	before := db.ridxPub.Load().ix.Len()
	if before < 2 {
		t.Fatalf("%d anchors: the test needs an interval to step to", before)
	}

	found, ready, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	calls := 0
	db.testHookLfRows = func() {
		calls++
		if calls == 2 { // the step to the second interval
			close(found)
			<-ready
		}
	}
	db.testHookPublishLower = func(s int) {
		if s == 1 {
			db.testHookPublishLower = nil
			close(ready)
			<-done
		}
	}
	var keys []string
	go func() {
		defer close(done)
		fc := flexCursor{lf: true}
		panicOn(db.lfSeekGE(&fc, "", false))
		for fc.positioned {
			for _, kv := range fc.rows[fc.kvIdx:] {
				keys = append(keys, kv.Key)
			}
			panicOn(db.lfNextInterval(&fc))
		}
	}()
	<-found
	// Split the second interval only: new keys among its rows.
	for i := 70; i < 200; i++ {
		_, err := db.sess().Put(fmt.Sprintf("k%04d5", i), []byte("w"+pad), 0)
		panicOn(err)
	}
	panicOn(db.sess().Sync())
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("no reader index published with a split")
	}
	if after := db.ridxPub.Load().ix.Len(); after <= before {
		t.Fatalf("no split: %d anchors before, %d after", before, after)
	}
	have := map[string]bool{}
	for i, k := range keys {
		if i > 0 && k <= keys[i-1] {
			t.Fatalf("row %d: %q after %q", i, k, keys[i-1])
		}
		have[k] = true
	}
	for i := 0; i < 200; i++ {
		if k := fmt.Sprintf("k%04d0", i); !have[k] {
			t.Fatalf("the scan stepping across the split lost %q (%d rows)", k, len(keys))
		}
	}
}
